# Databricks notebook source
spark.sql("""
    SELECT
        typeof(v)                         AS v_type,
        v:id::string                      AS id,
        v:name::string                    AS name,
        v:set::string                     AS set_code,
        v:prices.usd                      AS usd_raw,
        v:prices.usd::decimal(10,2)       AS usd_decimal,
        v:card_faces[0].name::string      AS face0_name,
        v:does_not_exist::string          AS missing_field
    FROM (
        SELECT parse_json(value) AS v
        FROM workspace.mtg.bronze_default_cards
        WHERE ingest_date = '2026-11-28'
        LIMIT 5
    )
""").show(truncate=False)

# COMMAND ----------

spark.sql("""
    WITH p AS (
        SELECT
            v:prices.usd        AS usd,
            v:prices.usd_foil   AS usd_foil,
            v:prices.usd_etched AS usd_etched,
            v:prices.eur        AS eur,
            v:prices.eur_foil   AS eur_foil,
            v:prices.eur_etched AS eur_etched,
            v:prices.tix        AS tix
        FROM (
            SELECT parse_json(value) AS v
            FROM workspace.mtg.bronze_default_cards
            WHERE ingest_date = '2026-11-28'
        )
    )
    SELECT
        price_type,
        count(*)                                                  AS unpivoted_rows,
        count_if(is_variant_null(raw))                            AS json_nulls,
        count_if(NOT is_variant_null(raw))                        AS real_prices,
        count_if(NOT is_variant_null(raw)
                 AND try_cast(raw AS decimal(10,2)) IS NULL)      AS failed_casts,
        min(try_cast(raw AS decimal(10,2)))                       AS min_price,
        max(try_cast(raw AS decimal(10,2)))                       AS max_price
    FROM p
    UNPIVOT (raw FOR price_type IN (usd, usd_foil, usd_etched, eur, eur_foil, eur_etched, tix))
    GROUP BY price_type
    ORDER BY real_prices DESC
""").show(truncate=False)

# COMMAND ----------

BRONZE = "workspace.mtg.bronze_default_cards"
TARGET = "workspace.mtg.silver_price_observation"

spark.sql(f"""
    CREATE OR REPLACE TABLE {TARGET} AS
    WITH builds AS (
        -- one download per Scryfall build: earliest download wins
        SELECT source_version, min(ingest_date) AS ingest_date
        FROM {BRONZE}
        GROUP BY source_version
    ),
    chosen AS (
        -- one build per UTC day: the latest build wins (grain decision B)
        SELECT *
        FROM builds
        QUALIFY row_number() OVER (
            PARTITION BY left(source_version, 8)
            ORDER BY source_version DESC
        ) = 1
    ),
    cards AS (
        SELECT parse_json(b.value) AS v, b.source_version, b.ingest_date, b.source_file
        FROM {BRONZE} b
        JOIN chosen c USING (source_version, ingest_date)
    ),
    wide AS (
        SELECT
            v:id::string                                         AS card_id,
            to_timestamp_ntz(source_version, 'yyyyMMddHHmmss')   AS source_generated_at_utc,
            v:prices.usd        AS usd,
            v:prices.usd_foil   AS usd_foil,
            v:prices.usd_etched AS usd_etched,
            v:prices.eur        AS eur,
            v:prices.eur_foil   AS eur_foil,
            v:prices.eur_etched AS eur_etched,
            v:prices.tix        AS tix,
            ingest_date,
            source_file
        FROM cards
    )
    SELECT
        card_id,
        CAST(source_generated_at_utc AS DATE) AS snapshot_date,
        source_generated_at_utc,
        price_type,
        CAST(raw AS DECIMAL(10,2))            AS price,
        ingest_date,
        source_file,
        current_timestamp()                   AS loaded_at
    FROM wide
    UNPIVOT (raw FOR price_type IN (usd, usd_foil, usd_etched, eur, eur_foil, eur_etched, tix))
    WHERE NOT is_variant_null(raw)
""")

# COMMAND ----------

spark.sql(f"""
    SELECT snapshot_date, source_generated_at_utc, ingest_date,
           count(*) AS row_count,
           count(DISTINCT card_id) AS priced_cards,
           count(*) = count(DISTINCT card_id, price_type) AS grain_unique
    FROM {TARGET}
    GROUP BY ALL
    ORDER BY snapshot_date
""").show(truncate=False)

# COMMAND ----------

CARD_TARGET = "workspace.mtg.silver_card_printing"

def face_val(field):
    return f"variant_get(f, '$.{field}', 'string')"

def scryfall_join(field):
    """Scryfall's convention: top-level value if present, else the non-empty face values joined with ' // '.
    Used where Scryfall has a precedent: type_line, mana_cost, oracle_text."""
    return f"""coalesce(
        v:{field}::string,
        CASE WHEN exists(faces, f -> {face_val(field)} IS NOT NULL)
             THEN array_join(filter(transform(faces, f -> {face_val(field)}), x -> x <> ''), ' // ')
        END)"""

def positional(field):
    """Every face keeps its slot, so you can tell which face a value belongs to: '3 // ' = front face only.
    Used where Scryfall has no top-level precedent: power, toughness, loyalty."""
    return f"""coalesce(
        v:{field}::string,
        CASE WHEN exists(faces, f -> {face_val(field)} IS NOT NULL)
             THEN array_join(transform(faces, f -> coalesce({face_val(field)}, '')), ' // ')
        END)"""


spark.sql(f"""
CREATE OR REPLACE TABLE {CARD_TARGET} AS
WITH latest AS (
    SELECT source_version, min(ingest_date) AS ingest_date
    FROM {BRONZE}
    WHERE source_version = (SELECT max(source_version) FROM {BRONZE})
    GROUP BY source_version
),
cards AS (
    SELECT parse_json(b.value) AS v, b.source_version, b.ingest_date, b.source_file
    FROM {BRONZE} b JOIN latest l USING (source_version, ingest_date)
),
faced AS (
    SELECT *, variant_get(v, '$.card_faces', 'array<variant>') AS faces FROM cards
)
SELECT
    -- keys and identity
    v:id::string                         AS card_id,
    coalesce(v:oracle_id::string,
             variant_get(try_element_at(faces, 1), '$.oracle_id', 'string')) AS oracle_id,
    v:name::string                       AS name,
    v:lang::string                       AS lang,
    v:set::string                        AS set_code,
    v:set_id::string                     AS set_id,
    v:set_name::string                   AS set_name,
    v:set_type::string                   AS set_type,
    v:collector_number::string           AS collector_number,
    v:rarity::string                     AS rarity,
    to_date(v:released_at::string)       AS released_at,
    v:layout::string                     AS layout,

    -- price drivers
    v:finishes::array<string>            AS finishes,
    v:digital::boolean                   AS digital,
    v:promo::boolean                     AS promo,
    v:promo_types::array<string>         AS promo_types,
    v:reprint::boolean                   AS reprint,
    v:reserved::boolean                  AS reserved,
    v:border_color::string               AS border_color,
    v:frame::string                      AS frame,
    v:frame_effects::array<string>       AS frame_effects,
    v:full_art::boolean                  AS full_art,
    v:textless::boolean                  AS textless,
    v:oversized::boolean                 AS oversized,
    v:booster::boolean                   AS booster,
    v:games::array<string>               AS games,

    -- gameplay. Scryfall-style where Scryfall has a convention, positional where it doesn't
    {scryfall_join('type_line')}         AS type_line,
    {scryfall_join('mana_cost')}         AS mana_cost,
    v:cmc::decimal(9,1)                  AS cmc,
    coalesce(v:colors::array<string>,
             CASE WHEN faces IS NOT NULL THEN array_distinct(flatten(transform(faces,
                 f -> coalesce(variant_get(f, '$.colors', 'array<string>'), cast(array() AS array<string>)))))
             END)                        AS colors,
    v:color_identity::array<string>      AS color_identity,
    v:keywords::array<string>            AS keywords,
    {scryfall_join('oracle_text')}       AS oracle_text,
    {positional('power')}                AS power,
    {positional('toughness')}            AS toughness,
    {positional('loyalty')}              AS loyalty,

    -- external ids
    v:tcgplayer_id::bigint               AS tcgplayer_id,
    v:cardmarket_id::bigint              AS cardmarket_id,

    -- full record and lineage
    v                                    AS card_json,
    to_timestamp_ntz(source_version, 'yyyyMMddHHmmss') AS source_generated_at_utc,
    ingest_date,
    source_file,
    current_timestamp()                  AS loaded_at
FROM faced
""")

# COMMAND ----------

# 1. Grain and coverage (should be unchanged)
spark.sql(f"""
    SELECT count(*) AS rows, count(DISTINCT card_id) AS distinct_ids,
           count(type_line) AS type_line, count(mana_cost) AS mana_cost, count(oracle_text) AS oracle_text
    FROM {CARD_TARGET}
""").show(truncate=False)

# 2. Does the Scryfall-style join reproduce Scryfall's own top-level values?
sf_join = lambda fld: f"""array_join(filter(transform(variant_get(card_json, '$.card_faces', 'array<variant>'),
                          f -> variant_get(f, '$.{fld}', 'string')), x -> x <> ''), ' // ')"""
spark.sql(f"""
    SELECT layout, count(*) AS cards,
           count(card_json:type_line) AS top_type_line,
           sum(CASE WHEN card_json:type_line::string = {sf_join('type_line')} THEN 1 ELSE 0 END) AS type_line_matches,
           count(card_json:mana_cost) AS top_mana_cost,
           sum(CASE WHEN card_json:mana_cost::string = {sf_join('mana_cost')} THEN 1 ELSE 0 END) AS mana_cost_matches
    FROM {CARD_TARGET}
    WHERE card_json:card_faces IS NOT NULL
    GROUP BY layout ORDER BY cards DESC
""").show(truncate=False)

# 3. Is "" really Scryfall's 'no cost' on single-faced lands?
spark.sql(f"""
    SELECT mana_cost = '' AS empty_cost, count(*) AS lands
    FROM {CARD_TARGET}
    WHERE card_json:card_faces IS NULL AND type_line LIKE '%Land%'
    GROUP BY ALL
""").show()

# 4. Same sample rows as before
spark.sql(f"""
    SELECT name, layout, mana_cost, power, toughness
    FROM {CARD_TARGET}
    WHERE name IN ('Balamb Garden, SeeD Academy // Balamb Garden, Airborne',
                   'Kuja, Genome Sorcerer // Trance Kuja, Fate Defied',
                   'Shaile, Dean of Radiance // Embrose, Dean of Shadow')
      AND lang = 'en'
""").show(truncate=False)