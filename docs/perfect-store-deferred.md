# Perfect Store later completion and visit exit

Approved 2026-12-01. GLs can leave a market visit through the X choice: keep working, save for later, or explicitly delete the visit. Saving for later confirms the actual visit times and preserves partial (including zero-answer) questionnaires. History opens the same questionnaire UI at the first unanswered question. Resuming never starts a day, adds a visit or increments market frequency.

`20261201162045_perfect_store_deferred_visits.sql` adds the service-only visit context and three invoker RPCs. It changes no historical rows. The context freezes the assigned questionnaire graph for that visit. The authenticated backend derives the GL identity, validates answers and mandatory visible questions, and uses an answer token plus transactional comparison to reject stale writes. Browser database roles cannot read the context or execute these RPCs. Legacy write endpoints reject context-backed GL runs so they cannot bypass this validation.

Explicit deletion validates every linked response, including the legacy reverse time-to-response FK, before atomically deleting responses/answers/context and the source time row. A failure rolls the entire transaction back. Completed or foreign responses block deletion. This does not generically delete independent market-frequency history or uploaded storage objects.

No arbitrary historical visit can open a new deferred run. New deferrals require today's recorded owned visit and an assigned active questionnaire. Existing deferred runs remain resumable after a day or quarter ends; no new completion deadline was specified. Local pending answers are scoped to GL and run; this is not full offline synchronization.

## Verification and release

Synthetic PGlite / loopback PostgREST tests exercise the real Express routes, SDK and exact migration. Fixtures mirror the production reverse FK. Coverage includes atomic deletion rollback, before-timer cancellation, completed/foreign protection, partial answers, zero-answer drafts, stale editors, required/rule validation, frozen questions, browser-role denial and unchanged visit times on resume. Real-App Chromium and narrow WebKit tests cover the exit choice, time confirmation, dashboard/history roundtrip and completion. Existing backend/frontend suites and both builds must pass.

Unchanged Auth/profile/day/list/time APIs have synthetic test boundaries; live photo uploads and authenticated business writes are not tested on production. Deploy schema, then backend, then frontend. Verify migration/grants, provider commit and health, shipped frontend asset and anonymous API denial read-only. A code rollback can restore the prior frontend/backend; leave the additive schema in place to preserve any saved drafts. Do not drop the context table after customers have used it.
