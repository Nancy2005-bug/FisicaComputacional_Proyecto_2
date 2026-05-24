"""
Capa GOLD
Lee desde Silver DIMENSIONAL (dim_ubicacion + dim_fecha + silver_staging)

Tablas producidas:
  1. ranking_puntos.parquet         — score anual por punto (lat/lon)
  2. estacionalidad_mensual.parquet — score mensual REGIONAL (12 filas)
  3. resumen_ejecutivo.parquet      — CROSS JOIN ranking x estacionalidad
  4. artifacts/*.csv                — exports para consumo externo
"""

import duckdb
import logging
from pathlib import Path

log = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(levelname)s | %(message)s")

# ── Rutas Silver (modelo dimensional) ────────────────────────────────────────
SILVER_HECHOS    = "data/silver/clima_cafe_silver.parquet"
SILVER_UBICACION = "data/silver/dim_ubicacion.parquet"
SILVER_FECHA     = "data/silver/dim_fecha.parquet"

# ── Rutas Gold ────────────────────────────────────────────────────────────────
GOLD_RANKING     = "data/gold/ranking_puntos.parquet"
GOLD_ESTACIONAL  = "data/gold/estacionalidad_mensual.parquet"
GOLD_RESUMEN     = "data/gold/resumen_ejecutivo.parquet"
GOLD_ESTAC_PARTS = "data/gold/estacionalidad_partitioned/"

LAT_MIN, LAT_MAX = 4.0, 6.0
LON_MIN, LON_MAX = -76.5, -74.5

TEMP_MIN_OPT, TEMP_MAX_OPT = 17.0, 23.0
RH_MIN_OPT,   RH_MAX_OPT   = 70.0, 85.0
RAIN_MIN_OPT               = 3.0
RAD_MIN_OPT                = 10.0


def _score_expr(prefix=""):
    p = f"{prefix}." if prefix else ""
    return f"""
        (CASE WHEN {p}temp_c    BETWEEN {TEMP_MIN_OPT} AND {TEMP_MAX_OPT} THEN 25 ELSE 0 END) +
        (CASE WHEN {p}rh_pct    BETWEEN {RH_MIN_OPT}   AND {RH_MAX_OPT}   THEN 25 ELSE 0 END) +
        (CASE WHEN {p}rain_mm   >= {RAIN_MIN_OPT}                           THEN 25 ELSE 0 END) +
        (CASE WHEN {p}rad_mj_m2 >= {RAD_MIN_OPT}                           THEN 25 ELSE 0 END)
    """


# ─────────────────────────────────────────────────────────────────────────────
# reconstruir la vista analítica desde las 3 tablas Silver
# Gold no lee el parquet plano — hace JOIN de dims para recuperar lat/lon/fecha
# ─────────────────────────────────────────────────────────────────────────────
def _crear_vista_silver(con) -> None:
    """
    silver_staging (hechos)
        JOIN dim_ubicacion ON id_ubicacion  → aporta lat, lon
        JOIN dim_fecha     ON id_fecha      → aporta fecha, anio, mes

    La vista resultante es equivalente al antiguo parquet plano.
    Es la única fuente de datos para todo lo que sigue en Gold.
    """
    con.execute(f"""
        CREATE OR REPLACE VIEW v_silver_analitico AS
        SELECT
            h.bronze_id,
            h.pk_silver,
            u.lat,
            u.lon,
            f.fecha,
            f.anio,
            f.mes,
            h.temp_c,
            h.rh_pct,
            h.rain_mm,
            h.rad_mj_m2,
            h.evap_pot_mm,
            h.processed_at
        FROM read_parquet('{SILVER_HECHOS}')    AS h
        JOIN read_parquet('{SILVER_UBICACION}') AS u ON h.id_ubicacion = u.id_ubicacion
        JOIN read_parquet('{SILVER_FECHA}')     AS f ON h.id_fecha     = f.id_fecha
    """)
    log.info("Vista v_silver_analitico construida (hechos + 2 dims).")


def _verificar_silver(con) -> int:
    n = con.execute("SELECT COUNT(*) FROM v_silver_analitico").fetchone()[0]
    if n == 0:
        raise ValueError("Silver vacío — abortando Gold.")
    log.info("Silver verificado: %d filas.", n)
    return n


# ─────────────────────────────────────────────────────────────────────────────
# Las tres funciones de construcción cambian FROM: ahora usan la vista
# La lógica de score, PKs, validacione siguen igual
# ─────────────────────────────────────────────────────────────────────────────
def _construir_ranking(con) -> int:
    Path("data/gold").mkdir(parents=True, exist_ok=True)
    score = _score_expr()

    con.execute(f"""
        CREATE OR REPLACE TABLE gold_ranking_staging AS
        SELECT
            CONCAT(CAST(ROUND(lat,6) AS VARCHAR), '|',
                   CAST(ROUND(lon,6) AS VARCHAR))   AS pk_gold,
            ROUND(lat, 6)                           AS lat,
            ROUND(lon, 6)                           AS lon,
            COUNT(*)                                AS dias_evaluados,
            SUM(CASE
                WHEN temp_c    BETWEEN {TEMP_MIN_OPT} AND {TEMP_MAX_OPT}
                 AND rh_pct    BETWEEN {RH_MIN_OPT}   AND {RH_MAX_OPT}
                 AND rain_mm   >= {RAIN_MIN_OPT}
                 AND rad_mj_m2 >= {RAD_MIN_OPT}
                THEN 1 ELSE 0 END)                  AS dias_optimos,
            ROUND(
                SUM(CASE
                    WHEN temp_c    BETWEEN {TEMP_MIN_OPT} AND {TEMP_MAX_OPT}
                     AND rh_pct    BETWEEN {RH_MIN_OPT}   AND {RH_MAX_OPT}
                     AND rain_mm   >= {RAIN_MIN_OPT}
                     AND rad_mj_m2 >= {RAD_MIN_OPT}
                    THEN 1.0 ELSE 0.0 END
                ) * 100.0 / NULLIF(COUNT(*), 0), 2) AS pct_optimos,
            ROUND(AVG({score}), 2)                  AS score_final,
            current_timestamp                       AS aggregated_at
        FROM v_silver_analitico                     -- ← antes: read_parquet(SILVER_PATH)
        WHERE lat BETWEEN {LAT_MIN} AND {LAT_MAX}
          AND lon BETWEEN {LON_MIN} AND {LON_MAX}
        GROUP BY ROUND(lat,6), ROUND(lon,6)
    """)

    dupes = con.execute("""
        SELECT COUNT(*) FROM (
            SELECT pk_gold, COUNT(*) c
            FROM gold_ranking_staging GROUP BY pk_gold HAVING c > 1
        )
    """).fetchone()[0]
    if dupes:
        raise ValueError(f"Gold ranking tiene {dupes} PK duplicadas.")

    n = con.execute("SELECT COUNT(*) FROM gold_ranking_staging").fetchone()[0]
    con.execute(f"COPY gold_ranking_staging TO '{GOLD_RANKING}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    log.info("Gold ranking: %d puntos → %s", n, GOLD_RANKING)
    return n


def _construir_estacionalidad(con) -> None:
    Path(GOLD_ESTAC_PARTS).mkdir(parents=True, exist_ok=True)

    con.execute(f"""
        CREATE OR REPLACE TABLE gold_estac_staging AS
        SELECT
            mes                                                AS pk_estacional_mes,
            ROUND(AVG(
                (CASE WHEN temp_c    BETWEEN {TEMP_MIN_OPT} AND {TEMP_MAX_OPT} THEN 25 ELSE 0 END) +
                (CASE WHEN rh_pct    BETWEEN {RH_MIN_OPT}   AND {RH_MAX_OPT}   THEN 25 ELSE 0 END) +
                (CASE WHEN rain_mm   >= {RAIN_MIN_OPT}                           THEN 25 ELSE 0 END) +
                (CASE WHEN rad_mj_m2 >= {RAD_MIN_OPT}                           THEN 25 ELSE 0 END)
            ), 2)                                              AS score_mensual_promedio,
            ROUND(STDDEV(
                (CASE WHEN temp_c    BETWEEN {TEMP_MIN_OPT} AND {TEMP_MAX_OPT} THEN 25 ELSE 0 END) +
                (CASE WHEN rh_pct    BETWEEN {RH_MIN_OPT}   AND {RH_MAX_OPT}   THEN 25 ELSE 0 END) +
                (CASE WHEN rain_mm   >= {RAIN_MIN_OPT}                           THEN 25 ELSE 0 END) +
                (CASE WHEN rad_mj_m2 >= {RAD_MIN_OPT}                           THEN 25 ELSE 0 END)
            ), 2)                                              AS variabilidad_score,
            ROUND(
                SUM(CASE
                    WHEN (
                        (CASE WHEN temp_c    BETWEEN {TEMP_MIN_OPT} AND {TEMP_MAX_OPT} THEN 25 ELSE 0 END) +
                        (CASE WHEN rh_pct    BETWEEN {RH_MIN_OPT}   AND {RH_MAX_OPT}   THEN 25 ELSE 0 END) +
                        (CASE WHEN rain_mm   >= {RAIN_MIN_OPT}                          THEN 25 ELSE 0 END) +
                        (CASE WHEN rad_mj_m2 >= {RAD_MIN_OPT}                          THEN 25 ELSE 0 END)
                    ) >= 75 THEN 1.0 ELSE 0.0 END
                ) * 100.0 / NULLIF(COUNT(*), 0), 2
            )                                                  AS confort_pct,
            current_timestamp                                  AS aggregated_at
        FROM v_silver_analitico                             -- ← fuente actualizada
        WHERE lat BETWEEN {LAT_MIN} AND {LAT_MAX}
          AND lon BETWEEN {LON_MIN} AND {LON_MAX}
        GROUP BY mes
        ORDER BY confort_pct DESC
    """)

    dupes = con.execute("""
        SELECT COUNT(*) FROM (
            SELECT pk_estacional_mes, COUNT(*) c
            FROM gold_estac_staging GROUP BY pk_estacional_mes HAVING c > 1
        )
    """).fetchone()[0]
    if dupes:
        raise ValueError(f"Gold estacionalidad tiene {dupes} PK duplicadas.")

    con.execute(f"COPY gold_estac_staging TO '{GOLD_ESTACIONAL}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    con.execute(f"""
        COPY gold_estac_staging TO '{GOLD_ESTAC_PARTS}'
        (FORMAT PARQUET, COMPRESSION ZSTD,
         PARTITION_BY (pk_estacional_mes), OVERWRITE_OR_IGNORE TRUE)
    """)
    log.info("Gold estacionalidad: %s", GOLD_ESTACIONAL)


def _construir_resumen_ejecutivo(con) -> None:
    con.execute("""
        CREATE OR REPLACE TABLE gold_resumen_staging AS
        SELECT
            CONCAT(CAST(r.lat AS VARCHAR), '|',
                   CAST(r.lon AS VARCHAR), '|',
                   CAST(e.pk_estacional_mes AS VARCHAR)) AS pk_resumen,
            r.lat,
            r.lon,
            r.score_final,
            r.dias_evaluados,
            r.dias_optimos,
            r.pct_optimos,
            e.pk_estacional_mes                          AS mes,
            e.score_mensual_promedio,
            e.variabilidad_score,
            e.confort_pct                                AS confort_pct_mes,
            ROUND(e.score_mensual_promedio - r.score_final, 2) AS desviacion_estacional,
            current_timestamp                            AS aggregated_at
        FROM gold_ranking_staging r
        CROSS JOIN gold_estac_staging e
        ORDER BY r.score_final DESC, e.pk_estacional_mes
    """)

    n        = con.execute("SELECT COUNT(*) FROM gold_resumen_staging").fetchone()[0]
    esperado = con.execute("SELECT COUNT(*) FROM gold_ranking_staging").fetchone()[0] * 12
    if n != esperado:
        log.warning("CROSS JOIN: esperado=%d, obtenido=%d", esperado, n)

    con.execute(f"COPY gold_resumen_staging TO '{GOLD_RESUMEN}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    log.info("Gold resumen ejecutivo: %d filas → %s", n, GOLD_RESUMEN)


def _exportar_a_csv(con) -> None:
    Path("artifacts").mkdir(parents=True, exist_ok=True)
    con.execute("""
        COPY (SELECT * FROM gold_ranking_staging ORDER BY score_final DESC)
        TO 'artifacts/ranking_puntos_elite.csv' (FORMAT CSV, HEADER)
    """)
    con.execute("""
        COPY gold_estac_staging
        TO 'artifacts/estacionalidad_mensual.csv' (FORMAT CSV, HEADER)
    """)
    con.execute("""
        COPY (SELECT * FROM gold_resumen_staging ORDER BY score_final DESC, mes)
        TO 'artifacts/resumen_ejecutivo.csv' (FORMAT CSV, HEADER)
    """)
    log.info("Artefactos CSV escritos en artifacts/")


def procesar_gold() -> None:
    con = duckdb.connect()
    try:
        con.execute("BEGIN")
        _crear_vista_silver(con)
        _verificar_silver(con)
        n_rank = _construir_ranking(con)
        _construir_estacionalidad(con)
        _construir_resumen_ejecutivo(con)
        _exportar_a_csv(con)
        con.execute("COMMIT")
        log.info("✅ Gold completado. Puntos ranking: %d", n_rank)

    except Exception as exc:
        con.execute("ROLLBACK")
        log.error("❌ ROLLBACK Gold — %s", exc)
        raise
    finally:
        con.close()


if __name__ == "__main__":
    procesar_gold()