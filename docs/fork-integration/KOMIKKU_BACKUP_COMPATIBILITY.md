# Komikku backup and SyncYomi compatibility

Status of the backup exchange with the Komikku fork (reference: Komikku `origin/main` `e8395722`) and of the
SyncYomi client. Statuses:

- **Verified**: implemented, and covered by a test.
- **Not runtime-verified**: implemented, but not yet exercised against a real Komikku install or SyncYomi server.
- **Kept, not applied**: restored, stored per user and exported again. Suwayomi has no feature that uses it.
- **Missing**: not implemented.

## Backup fields

| Field(s) | Status | Notes |
|---|---|---|
| Root 106 extension stores | Kept, not applied (Verified) | Never installs or trusts anything; it is only re-exported |
| Root 600 saved searches, 610 feeds | Kept, not applied (Verified) | |
| Root 602 source categories | Kept, not applied (Verified) | |
| Root 11001 sync items | Kept, not applied (Verified) | Payload is kept as opaque bytes |
| Root 11000 deletions | Applied during sync | See the SyncYomi table. A plain backup restore does not apply them |
| Manga 107, 113, 114, 600, 601, 10001, 10002 | Kept, not applied (Verified) | Keyed by source + url per user |
| Manga 602/603/800–805 custom metadata | Verified | Maps to the shared metadata overrides |
| Manga 10000 customInfoIncluded | Verified | `true`: overrides the payload omits are cleared. `null` (older payloads): nothing is cleared. An external metadata provider mode is never cleared |
| History 3 readDuration | Kept, not applied (Verified) | |
| Category 905/906 dates | Kept, not applied (Verified) | Keyed by uid, or by name without one |
| Chapter 14 bookmark color | Verified | A stated color wins, including the default. Only an absent field keeps the local color |

Lists that a backup carries replace the stored ones. An empty list cannot be told apart from an absent one in
protobuf, so an empty list keeps what was stored.

Storage: the `FORK_BACKUP_COMPAT` table, created idempotently by `ForkSchema`.

## SyncYomi

| Item | Status |
|---|---|
| The cursor, v1 ETag, last full sync and acknowledged category deletions are committed only after a successful restore | Verified |
| A restore with per-manga errors counts as failed during sync, so the same changes come back next time | Verified |
| A failed v1 push returns no backup | Implemented |
| Chapter deletions are sent as `items` plus legacy `deletedChapters` and cleared on 2xx | Verified |
| Deletions are retried on network errors and 5xx; the merge is sent once | Implemented |
| 30-minute read and 5-minute write timeout for the merge (the server merges the whole library before it answers), 5/1-minute elsewhere; the merge is not sent again once the server has received it; a full sync is sent in the parts the server suggests when its capabilities offer `parts` (SyncYomi protocol v2, "Full sync in parts"), each part judged against the cursor held before the run, the smallest returned cursor kept; `X-App-Name: Suwayomi`, `X-App-Version` | Verified (headers) |
| Sync payloads carry the kept Komikku data | Implemented |
| Manga tombstones from "clear database" (with time `at`), cleared only when `applied` covers every item | Verified |
| Pending deletions are stored in `FORK_SYNC_PENDING_DELETION`; queues of older builds are moved over from the preferences | Verified |
| History tombstones | Not applicable: Suwayomi has no history removal to report |
| Source-category tombstones | Missing (Suwayomi has no source categories) |
| Incoming manga tombstones: the manga leaves the syncing user's library only when the tombstone has a time and the user's row is older. Shared rows are never deleted | Verified |
| Incoming history tombstones clear the user's read time when it is not newer | Verified |
| Incoming category tombstones (`uid:` / `name:`) remove the user's category without queuing it back | Implemented |
| Incoming chapter tombstones | Left to the next source refresh, which owns the shared chapter list |
| Incoming saved search, source category and settings tombstones | Not applied (no Suwayomi equivalent) |
| Capabilities: the `features` list is stored and the probe is refreshed daily. Manga tombstones are only sent to servers that list `items` | Verified |
| 429 on merge: the cursor is kept and no request is made before `Retry-After` (default 60 s, capped at 24 h) | Verified |
| 413 on merge: fails with an explanation and keeps the cursor | Verified |
| Multipart/resumable full sync | Missing: unmodified SyncYomi offers no such endpoint, and Komikku `origin/main` has none either |
| Sync matches categories by uid. Two different uids are never merged, even with the same name. Only where one side has no uid does the name path (`Parent/Child`) decide. This covers the v1 merge, manga category mapping and local category removal | Verified (v1 merge); implemented (removal) |

## Performance

`LargeLibraryPerfTest` is opt-in: `./gradlew :server:test -PperfManga=50000 --tests '*LargeLibraryPerfTest*'`. The test JVM
gets a 4 GB heap; pass `-PperfHeap=...` to change it. It seeds library manga with ten chapters each, half of them read,
exports a backup, adds a Komikku merged entry to every manga and restores it, then exports again.

Measured on 2026-12-11 on a developer machine with H2, run once each:

| Library | Payload | Export | Restore | Export after restore |
|---|---|---|---|---|
| 2,000 manga / 20,000 chapters | 1.1 MiB | 1.5 s | 6.5 s | 0.5 s |
| 50,000 manga / 500,000 chapters | 28.4 MiB | 10.4 s | 3 min 22 s | 27.3 s |

Restore time grows linearly, at about 4 ms per manga. The Komikku-only data is written in one batched upsert per
1,000 manga.

## API and WebUI

- GraphQL `keptBackupData` (read-only) lists the caller's kept extension stores, saved searches, source categories and
  feeds, and counts the kept sync items and manga with Komikku-only fields. Covered by `KeptBackupDataGraphQLTest`.
- WebUI: Settings → Backup has a "Kept from other apps" section, hidden while there is nothing to show.
- Checked on a scratch server: a hand-made Komikku-style backup was restored and its data appeared in the query and the
  WebUI section.

## Check against an unmodified SyncYomi server

On 2026-12-11, SyncYomi v1.9.1 was tested: the official Windows release, SHA-256 checked against the release checksums.
It ran locally with a throwaway account and database, against a scratch Suwayomi built from this branch, using a
hand-made Komikku-style backup.

- The capabilities probe reports v2 with `parts`, `items`, `known-fields`, `tracker-unlinks` and `keeps-unstated-lists`.
- The first sync (a full converge) succeeded. The server snapshot then held the kept extension repo, saved search,
  source category and manga.
- Later delta syncs succeeded. They upload only the three kept root lists, which the server leaves unchanged (`written: 0`).
- A manga deleted by another device (`POST /deletions` with `at`) left Suwayomi's library on the next sync.
- **Fixed: deletions undone right after the first sync.** The one-time CONVERGE sync after M0063 used to give every
  merged manga `version + 1` and `lastModifiedAt = now`. SyncYomi lets an upload win against a tombstone when its
  `version` or `lastModifiedAt` is newer, so the next upload undid deletions made on other devices in the meantime.
  CONVERGE now adopts the server's version and time, and bumps only manga whose local copy adds something the server
  lacks: library membership, or a category link. Covered by `ConvergeRestoreTest`. Rerun against the real server on
  fresh data: after the converge sync, another device deleted the manga, and the next Suwayomi sync uploaded only the
  kept lists. The manga stayed deleted on the server and left Suwayomi's library.

## Not done

- Editing or using the kept data (running a saved search, browsing a feed, installing from a kept repository, reading merged manga). The kept data can only be viewed.
- Tests against a real Komikku install.
- An automated test against a real SyncYomi server. The check below was done by hand.
