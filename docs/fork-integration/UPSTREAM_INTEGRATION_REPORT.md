# Upstream integration report (second sync, November–December 2026)

Second sync on top of the October 2026 integration (see `UPSTREAM_INTEGRATION.md`). Everything is local; nothing was
pushed. This file is the authoritative copy for both repositories (the WebUI README links here).

## Commits

| | Server | WebUI | Launcher |
|---|---|---|---|
| Fork before this sync | `f8324fe9` (`backup/main-pre-upstream-20261113`) | `5f0ca5ab` (`backup/master-pre-upstream-20261113`) | unchanged |
| Upstream target, first pass (2026-11-13) | `d5215280` | `c3f45cc8` | – |
| Fork after first pass | `982fea66` | `8b00f915` | – |
| Upstream target, second pass (2026-12-09) | `4081b05f` | `fa1a4900` | no new commits |
| Fork after second pass | `293107cc` (`main`) | `712e3e6b` (`master`) | unchanged |
| Upstream commits integrated since October | 77 | 54 | 0 |
| Fork divergence afterwards | 0 behind, 121 ahead | 0 behind, 98 ahead | 0 behind |
| Server revision / WebUI revision | `r2633` | `r3705` | – |

Strategy: one merge per pass (`--no-ff`, ancestry preserved), conflicts resolved hunk by hunk. Upstream was checked
again before final validation; both forks were 0 commits behind.

## New upstream features and fixes now in the forks

Server
- MangaBaka tracker upstream (#2397): the fork keeps its own implementation (see exclusions).
- REST API endpoints removed (#2512); GraphQL token URLs for files (`/api/graphql/files/...`), incl. backup download.
- SyncYomi: library removals, history-only changes and chapters dropped by a source are now reported (#2508, #2420);
  standalone reading history restored from file backups (#2471); backup restore timeout fix (#2474).
- OPDS: unified chapter entries, fixed chapter/library feeds (#2505); KOReader-aligned progress sync (#2429).
- Covers: the old cover is kept until the new one downloaded (#2417), cached covers kept on restore (#2554),
  cached images found without listing the directory (#2556).
- WebView/CEF: Android-semantics JavaScript evaluation, dead renderer reporting, `Context.Resources`, more
  boundary-interface methods, JPEG streaming, lazy CEF start (#2417–#2559).
- Windows tray fix (#2500), EPUB path fix on Windows (#2460), capability advertisement (#2575).
- Dependency updates: Gradle 9.9.2, serialization 1.13.0, logback, bouncycastle, jsoup 1.24.1, dex2jar, polyglot,
  jackson, mockk, apksig.

WebUI
- User settings queries/mutations and an "include user settings" backup flag.
- MUI CSS variables, `Notifications` API (replaces the fork's `makeToast`), library re-sort on data change,
  duplicates page fix, migration fixes, infinite-scroll fixes, fetch-API `blob:`/`data:` handling, app initialization fixes.

## Conflicts and decisions

| Area | Decision |
|---|---|
| MangaBaka tracker (both sides had id 11) | Fork implementation kept (score-type fallback while not logged in, id resolution, completion checks); upstream's duplicate `MangaBakaUserProfile` dropped; single `MANGABAKA = 11` |
| `BackupMangaHandler.backup` | Fork prefetching structure kept; upstream sync additions ported: `removedSince` parameter, `removed` library entries, `favorite`, chapter `fetchedAt` in change detection and `lastModifiedAt` |
| `createBackup` | Returns upstream's token URL; fork's `createBackupAsync` and flag defaults kept |
| `Chapter.updateChapterListDatabase` | Upstream's SyncYomi tombstones first, then the fork's `ChapterVisibilityService.recomputeForManga` |
| `ArchiveProvider` | Upstream's try/use and `NoSuchFileException` handling, with the fork's legacy-aware CBZ path |
| `MangaController` | Upstream (REST removed) |
| OPDS repositories | Upstream's single-query counts; fork's `chapterVisibleOp()` re-added to every unread predicate (blacklisted/merge-hidden chapters are never unread) |
| `HasDuplicateChaptersForMangaDataLoader` | Fork's name-based duplicate detection kept (S18); upstream's chapter-number grouping and its test were not taken; the test now covers the fork semantics |
| Release workflow | Fork's Windows-only build kept |
| WebUI toasts | All 40 fork `makeToast` calls moved to `Notifications.success/info/warn/error/show` |
| WebUI library tabs | Fork's nested tree + hidden categories filter, with upstream's `isDefaultCategory` rule |
| WebUI chapter card | Upstream CSS-variable colour; fork's 0.6 opacity for blacklisted/merge-hidden chapters |
| `includeUserSettings` | Existed in the fork and was added upstream under the same name; duplicates removed, single flag |
| Generated GraphQL | Regenerated against the merged server |
| `versionToServerVersionMapping.json` | `PREVIEW` → `r2610` for the first pass; bump to the final server revision when releasing |

## Custom features preserved

All features in `FORK_FEATURE_INVENTORY.md` remain (nested/smart/hidden categories, category update intervals, smart
scanlator merge, chapter blacklist, coloured bookmarks and filters, unified tracker editing, preferred tracker,
metadata autofill, MangaBaka, metadata editing, visibility-aware counts/downloads, multi-user isolation).

## Replaced by upstream equivalents
- WebUI `makeToast` → upstream `Notifications`.
- WebUI duplicates-page fix: upstream's version was taken (auto-merged).
- No server feature was replaced.

## Excluded upstream changes
- Upstream MangaBaka tracker files (superseded by the fork's, which is a strict superset in behaviour).
- Upstream's chapter-number duplicate query (changes the fork's S18 semantics).
- Upstream's multi-platform release step (the fork publishes Windows only).

## Database migrations
Upstream added `M0068_MoveKoreaderHashToChapter` (numbered migration, taken as is; the fork has no numbered
migrations, so there is no numbering conflict). Fork schema changes stay in `ForkSchema` (idempotent,
post-migration). The migration only ran against the disposable test database; it was not run against an upgraded
copy of a real fork database in this sync.

## Compatibility
- Protobuf field numbers unchanged. `BackupManga.favorite` is now written for library entries and removals.
- Existing databases/backups unaffected; the October fillermark → blacklist migration still runs automatically.
- API clients: REST endpoints removed upstream are removed here too.

## Validation (this sync)

| Check | Result |
|---|---|
| Server compile (main + test) | passed |
| ktlint | passed |
| Server tests (`:server:test -PtestServerPort=4598`) | 542 tests, 0 failures after adapting the duplicates test |
| Scratch server startup (`:server:run`, disposable root, port 4590) | started; GraphQL answered |
| GraphQL codegen against the merged server | passed; schema and all documents validated |
| WebUI `tsc`, oxlint, oxfmt, i18n extract, production build | passed |
| WebUI unit tests | none exist (`test` script is a placeholder) |
| Browser end-to-end of every custom feature | **not repeated** this sync; verified in the first pass only |
| SyncYomi against a real remote | **not run**; unit/compile coverage only |
| Performance on a 41,500-manga library | **not measured**; the fork's prefetch backup path is kept and unread counts are still single queries |

Known issue found: the shaded jar (`server/build/Suwayomi-Server-*.jar`) contains two copies of
`android.net.Network` and `android.content.res.Resources` (AndroidCompat's and the android stubs'); launched with
`java -jar` it fails with `NoSuchMethodError: android.net.Network.<init>(int)`. `gradlew :server:run` works.
`shadowJar` uses `DuplicatesStrategy.INCLUDE` as upstream does; verify the packaged Windows bundle before releasing.

## Limitations
- Manual metadata overrides (custom title, author, artist, description, genres, status, cover) are not yet written to
  backups although `BackupManga` declares the Komikku fields (602, 603, 800–805). Not part of this sync.
- Other Komikku fork features beyond the eight ported ones are not implemented.
