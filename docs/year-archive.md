# Jahresabschluss (year archive), 2026-12-11

Admins can close a year (1 January up to a chosen day of that year). The data of that period leaves the admin dashboard, the admin lists and the default exports. On every affected page the year stays reachable as one collapsed row ("Archiv 2026"). The row loads nothing until someone opens it, then shows a loading animation and the year in the usual view of that page: the row only wraps the page's normal UI.

The row sits where the year belongs in time. Entries newer than the closed period stay above it, older entries (for example last year's, which are not archived and still count in all figures) stay below it: Vorverkauf, Produktersatz and NaRa lists by entry date, Zeiterfassung between the days (date view), Vorbesteller between the past waves (by end date). On the dashboard the row follows the wave sections. In the Zeiterfassung GL view, which is sorted by name, the rows follow the list.

**Nothing is deleted or changed.** Closing a year inserts one row into `public.data_archives`. Every business row stays exactly as it is. "Rückgängig" sets `restored_at` on that row, and everything appears in the normal lists again.

## Trigger

Admin panel → **Archiv** (below Produkte, admins only):

1. Choose the year and the last day ("Bis einschließlich", default: 31.12. or yesterday). The start is always 01.01.
2. **Vorschau laden** shows how many rows of each kind belong to the period.
3. Type the year and click **Jahr … abschließen**.

The database function `create_data_archive` checks everything again: admin role, period (01.01. to a day before today, same year), typed year, no other active archive for that year, and preview counts equal to the counts at that moment. If anything was added or changed since the preview, it refuses (409) and the admin reloads the preview. A period without data cannot be closed. One active archive per year, so periods never overlap. The archive row cannot be deleted or edited (trigger), and a restored archive stays restored. To change the end date, undo and close again.

## What belongs to a closed period

Shared by the SQL counts (`data_archive_counts`) and the backend filters (`src/utils/dataArchive.ts`):

| Data | Rule |
| --- | --- |
| Wellen, plus their Vorbestellungen and Wellen-Fotos | `wellen.end_date` in the period (deleted waves included for their rows) |
| Vorverkauf / Produktersatz, NaRa Incentive, Marktbesuche (Zeiterfassung) | `created_at` as a Vienna calendar day |
| Fragebogen-Antworten | `completed_at`, else `started_at`, as a Vienna calendar day |
| Zusatz-Zeiteinträge | `entry_date` |
| Arbeitstage (day tracking) | `tracking_date` |

Never archived: products, markets, users, Gebietsleiter, customer access, Fragebogen definitions.

## Where the filter applies

- Admin and customer list endpoints: by default leave active archives out; `?archive=<id>` returns exactly that period. Customers can open years of the pages they may view; only admins see the Archiv page.
- An explicit date range always returns exactly that range, closed days included (for example Diäten of a closed month, the Fragebogen distribution export with dates, the dashboard export with a Zeitraum).
- Dashboard export: "Datenbestand" choice (current data or one closed year).
- **Gebietsleiter requests are never filtered.** The GL app behaves exactly as before (history, 14-day edit window, Wochen-Check, open photos).
- Not filtered on purpose, so nothing disappears there: Fotos page, Aktionsverlauf, market detail history, legacy Vorverkauf-Wellen, customer-portal exports, single-wave export and detail views opened by id.

## Deploy order

Migration `20261211100000_year_archive.sql` → backend → frontend. Before the migration exists, the backend treats the missing table as "no archives" and works as before. Deploying does not close any year: that only happens on the Archiv page.

## Tests

All tests use PGlite with the production table structure (`tests/fixtures/prod-schema-2026-12-11.json`, structure only) and synthetic rows; requests to any host other than 127.0.0.1 are blocked. From `backend/`:

```sh
node --import tsx --test tests/yearArchiveRoute.test.mjs tests/dataArchiveScope.test.mjs
node --import tsx ../frontend/tests/year-archive-browser.mjs            # Chromium
node --import tsx ../frontend/tests/year-archive-browser.mjs --webkit   # WebKit
node --import tsx --test ../frontend/tests/archiveTimeline.test.mjs     # placement of the year rows
node --import tsx scripts/year-archive-preview.mjs                      # click through it yourself
```

The preview serves http://127.0.0.1:5251 with the same isolated data (logins `admin@example.test` and `customer@example.test`, password in `tests/helpers/yearArchiveHarness.mjs`). Data resets on every start.

The route tests check counts at the Vienna day boundaries, that closing and undoing leave every business table byte-identical (row hash per table), the role checks, stale previews, concurrent closes, the 1000-row paging of day tracking and the exports. The browser flow closes a year, opens the year row on every affected page (collapsed first, no request before opening, loading state, content), checks Diäten for a closed month, the export choice, the customer view and the undo.
