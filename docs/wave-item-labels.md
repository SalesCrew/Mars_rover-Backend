# Wave descriptions and date notes

Decision: 30 November 2026, SIMPL card a0b021f8-670d-4b15-ad74-621ebdc3c696, explicitly approved for production by Kilian.

The existing wave-item description (`name`) is editable after selecting a catalog article. It may include dates such as `13.02./16.02. – Action`. Keep catalog selection mandatory for new rows. Article number, catalog key, VE and prices remain server-controlled. Do not infer prices or identity from a custom label.

The earlier price task (SIMPL c59a87c3-93dd-4edb-b087-09a84546f139, comments 11–12 November) prohibited manual product entry and required the price valid in the quarter of GL entry. The new request relaxes the label lock, not the catalog/price requirement. No current blocking decision was found in that thread, the new task, the project handover and the existing backfill reports.

Trade-offs and bounds:
- Dates are free display text, not scheduling fields or pricing dates. Repeated appearances of one SKU in a quarterly wave use separate item rows/IDs with distinct descriptions.
- Reports resolve the current item label. Editing it also changes the displayed label of old bookings, without changing their stored price, SKU, quantity, timestamp or provenance.
- Unlinked historical descriptions remain protected: they may be the only source evidence for outstanding article mappings. Link the verified SKU/VE first, then edit its label.
- The existing name columns support 255 characters. Empty/overlong labels are rejected; omitted names from older clients retain the stored/default label.
- No database migration, master-catalog update, historical backfill or automatic repricing is part of this feature.

Tests must use generated catalogs/bookings and an isolated PostgreSQL. Never use supplier workbooks or production records as test fixtures.
