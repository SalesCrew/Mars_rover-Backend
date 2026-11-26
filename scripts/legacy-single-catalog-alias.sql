-- Parameters: year, quarter, existing wave UUID, exact article number.
-- A one-piece carton is the same order unit as a legacy single with VE = 1.
-- Add a catalog classification only; never update wave lines or bookings.
-- Price, import, supplier cell and date/approval remain those of the source.
WITH input AS (
  SELECT $1::integer AS year, $2::integer AS quarter,
         $3::uuid AS wave_id, $4::text AS article
), legacy AS (
  SELECT e.id FROM public.wellen_einzelprodukte e
  JOIN public.wellen w ON w.id=e.welle_id
  JOIN input i ON i.wave_id=e.welle_id AND i.article=e.artikel_nr
  WHERE NOT w.is_deleted AND e.catalog_key IS NULL
    AND e.ve=1 AND (e.ve_size IS NULL OR e.ve_size=1)
    AND (e.vpe IS NULL OR e.vpe=1)
), sources AS (
  SELECT c.* FROM public.quarter_price_catalog c
  JOIN input i ON i.year=c.year AND i.quarter=c.quarter AND i.article=c.artikel_nr
  WHERE c.item_type='kartonware' AND c.units_per_ve=1
    AND EXISTS (SELECT 1 FROM legacy)
), inserted AS (
  INSERT INTO public.quarter_price_catalog
    (year,quarter,department,item_type,artikel_nr,name,units_per_ve,
     price_per_order,import_id,source_cell,scope_note,source_valid_from,source_note)
  SELECT s.year,s.quarter,s.department,'einzelprodukt',s.artikel_nr,s.name,
    s.units_per_ve,s.price_per_order,s.import_id,s.source_cell,
    concat_ws(' · ',nullif(s.scope_note,''),
      '1er-Gebinde: zusätzliche Zuordnung für bestehende Einzelprodukt-Welle; Preisquelle '||s.id::text),
    s.source_valid_from,s.source_note
  FROM sources s
  WHERE (SELECT count(*) FROM sources)=1
    AND NOT EXISTS (
      SELECT 1 FROM public.quarter_price_catalog t
      WHERE t.year=s.year AND t.quarter=s.quarter AND t.artikel_nr=s.artikel_nr
        AND t.item_type='einzelprodukt'
    )
  ON CONFLICT (year,quarter,catalog_key) DO NOTHING
  RETURNING id,catalog_key,year,quarter,artikel_nr,units_per_ve,
            price_per_order,import_id,source_cell,source_valid_from,source_note
)
SELECT * FROM inserted;
