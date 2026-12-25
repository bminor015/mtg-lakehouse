# Databricks notebook source
latest = spark.sql(f"SELECT max(source_version) AS sv FROM {BRONZE}").first().sv

spark.sql(f"""
    WITH cards AS (
        SELECT parse_json(value) AS v
        FROM {BRONZE}
        WHERE source_version = '{latest}'
          AND ingest_date = (SELECT min(ingest_date) FROM {BRONZE} WHERE source_version = '{latest}')
    ),
    total AS (SELECT count(*) AS n FROM cards)
    SELECT
        e.key,
        count(*) AS present,
        round(100 * count(*) / max(t.n), 1) AS pct_present,
        sum(CASE WHEN is_variant_null(e.value) THEN 1 ELSE 0 END) AS json_nulls,
        substring(array_join(collect_set(schema_of_variant(e.value)), ' | '), 1, 70) AS types
    FROM cards, LATERAL variant_explode(v) e, total t
    GROUP BY e.key
    ORDER BY present DESC, e.key
""").show(150, truncate=False)

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW latest_cards AS
    SELECT parse_json(value) AS v
    FROM {BRONZE}
    WHERE source_version = '{latest}'
      AND ingest_date = (SELECT min(ingest_date) FROM {BRONZE} WHERE source_version = '{latest}')
""")

# Which layouts are missing a top-level oracle_id, and do their faces have one?
spark.sql("""
    SELECT v:layout::string AS layout,
           count(*) AS cards,
           count(v:card_faces[0].oracle_id) AS face0_has_oracle,
           count(v:card_faces[1].oracle_id) AS face1_has_oracle,
           sum(CASE WHEN v:card_faces[0].oracle_id::string = v:card_faces[1].oracle_id::string
                    THEN 1 ELSE 0 END) AS faces_share_oracle
    FROM latest_cards
    WHERE v:oracle_id IS NULL
    GROUP BY ALL ORDER BY cards DESC
""").show(truncate=False)

# For cards with faces: which fields stay at the top level, by layout?
spark.sql("""
    SELECT v:layout::string AS layout,
           count(*) AS cards,
           count(v:mana_cost)  AS top_mana_cost,
           count(v:colors)     AS top_colors,
           count(v:type_line)  AS top_type_line,
           count(v:oracle_text) AS top_oracle_text,
           count(v:image_uris) AS top_image_uris
    FROM latest_cards
    WHERE v:card_faces IS NOT NULL
    GROUP BY ALL ORDER BY cards DESC
""").show(truncate=False)

# COMMAND ----------

# 1. Grain and coverage
spark.sql(f"""
    SELECT count(*) AS rows, count(DISTINCT card_id) AS distinct_ids,
           count(oracle_id) AS oracle_id, count(type_line) AS type_line,
           count(mana_cost) AS mana_cost, count(oracle_text) AS oracle_text,
           count(colors) AS colors, count(cmc) AS cmc
    FROM {CARD_TARGET}
""").show(truncate=False)

# 2. Does joining faces with ' // ' reproduce Scryfall's own top-level values?
join_faces = lambda fld: f"""array_join(transform(variant_get(card_json, '$.card_faces', 'array<variant>'),
                             f -> coalesce(variant_get(f, '$.{fld}', 'string'), '')), ' // ')"""
spark.sql(f"""
    SELECT layout, count(*) AS cards,
           count(card_json:type_line) AS top_type_line,
           sum(CASE WHEN card_json:type_line::string = {join_faces('type_line')} THEN 1 ELSE 0 END) AS type_line_matches,
           count(card_json:mana_cost) AS top_mana_cost,
           sum(CASE WHEN card_json:mana_cost::string = {join_faces('mana_cost')} THEN 1 ELSE 0 END) AS mana_cost_matches
    FROM {CARD_TARGET}
    WHERE card_json:card_faces IS NOT NULL
    GROUP BY layout ORDER BY cards DESC
""").show(truncate=False)

# 3. Eyeball a few combined rows
spark.sql(f"""
    SELECT name, layout, mana_cost, colors, power, toughness, substring(oracle_text, 1, 60) AS oracle_text_head
    FROM {CARD_TARGET}
    WHERE layout IN ('modal_dfc', 'transform') AND lang = 'en'
    LIMIT 6
""").show(truncate=False)

# COMMAND ----------

spark.sql(f"""
    WITH x AS (
        SELECT layout, name, 'type_line' AS field,
               card_json:type_line::string AS scryfall, {join_faces('type_line')} AS joined
        FROM {CARD_TARGET}
        WHERE card_json:card_faces IS NOT NULL AND card_json:type_line IS NOT NULL
        UNION ALL
        SELECT layout, name, 'mana_cost',
               card_json:mana_cost::string, {join_faces('mana_cost')}
        FROM {CARD_TARGET}
        WHERE card_json:card_faces IS NOT NULL AND card_json:mana_cost IS NOT NULL
    ),
    m AS (
        SELECT *, row_number() OVER (PARTITION BY layout, field ORDER BY name) AS rn
        FROM x
        WHERE scryfall <> joined
    )
    SELECT layout, field, name, scryfall, joined
    FROM m WHERE rn <= 4
    ORDER BY layout, field, name
""").show(50, truncate=False)

# COMMAND ----------

spark.sql("""
    WITH obs AS (
        SELECT
            snapshot_date,
            price,
            lag(price) OVER (
                PARTITION BY card_id, price_type ORDER BY snapshot_date
            ) AS prev_price,
            lag(snapshot_date) OVER (
                PARTITION BY card_id, price_type ORDER BY snapshot_date
            ) AS prev_date
        FROM workspace.mtg.silver_price_observation
    )
    SELECT
        snapshot_date,
        count_if(prev_date = date_sub(snapshot_date, 1))                          AS compared,
        count_if(prev_date = date_sub(snapshot_date, 1) AND price <> prev_price)  AS changed,
        count_if(prev_date = date_sub(snapshot_date, 1) AND price >  prev_price)  AS went_up,
        count_if(prev_date = date_sub(snapshot_date, 1) AND price <  prev_price)  AS went_down
    FROM obs
    GROUP BY snapshot_date
    ORDER BY snapshot_date
""").show(truncate=False)