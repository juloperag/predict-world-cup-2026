"""
util.py
=======
Módulo de utilidades para el pipeline de ingesta de datos históricos del
Predictor de Partidos Mundial 2026.

Responsabilidades:
  · Constantes de configuración (slugs soccerdata, participantes por Mundial).
  · Diccionario de mapeo ISO y helpers de normalización.
  · DDL y creación del esquema SQLite.
  · Extracción de partidos WC y WCQ vía soccerdata.FBref.
  · Extracción de ratings Elo vía eloratings.net.
  · Carga a SQLite (INSERT OR IGNORE, orden FK-safe).
  · Verificación de carga.

El notebook solo importa desde aquí y ejecuta el flujo.
"""

from __future__ import annotations

import hashlib
import logging
import sqlite3
import time
import numpy as np
import warnings
from pathlib import Path
from typing import Optional

import pandas as pd
import requests
import soccerdata as sd

warnings.filterwarnings("ignore", category=FutureWarning)
warnings.filterwarnings("ignore", category=UserWarning)

log = logging.getLogger("ingestion")

# ─────────────────────────────────────────────────────────────────────────────
# SECCIÓN 1 — Constantes de configuración
# ─────────────────────────────────────────────────────────────────────────────

DB_FILENAME = "world_cup_historic.db"

# Nombre canónico del torneo por año (columna `tournament` en match_results)
WORLD_CUP_SEASONS: dict[str, str] = {
    "2014": "2014 FIFA World Cup",
    "2018": "2018 FIFA World Cup",
    "2022": "2022 FIFA World Cup",
}

# Slug de soccerdata para el torneo principal
SD_WC_LEAGUE = "INT-World Cup"

# Comps que identifica soccerdata/FBref como partido del Mundial o de WCQ.
# Se usan para clasificar las filas de df_stats_raw (que contiene toda la temporada).
_WC_COMP_KEYWORDS:  frozenset[str] = frozenset(["final", 
    "semi-finals", 
    "round of 16", 
    "quarter-finals", 
    "group stage", 
    "round of 32",
    "Third-place match"])

_FRIENDLY_COMP_KEYWORDS: frozenset[str] = frozenset([
    "friendlies (m)"
])

# Selecciones clasificadas a cada Mundial (ISO-3, fuente: registros FIFA)
WC_PARTICIPANTS: dict[str, set[str]] = {
    "2014": {
        "BRA", "CRO", "MEX", "CMR", "ESP", "NED", "CHI", "AUS",
        "COL", "GRE", "CIV", "JPN", "URU", "CRC", "ENG", "ITA",
        "SUI", "ECU", "FRA", "HON", "ARG", "BIH", "IRN", "NGA",
        "GER", "POR", "GHA", "USA", "BEL", "ALG", "RUS", "KOR",
    },
    "2018": {
        "RUS", "KSA", "EGY", "URU", "POR", "ESP", "MAR", "IRN",
        "FRA", "AUS", "PER", "DEN", "ARG", "ISL", "CRO", "NGA",
        "BRA", "SUI", "CRC", "SRB", "GER", "MEX", "SWE", "KOR",
        "BEL", "PAN", "TUN", "ENG", "POL", "SEN", "COL", "JPN",
    },
    "2022": {
        "QAT", "ECU", "SEN", "NED", "ENG", "IRN", "USA", "WAL",
        "ARG", "KSA", "MEX", "POL", "FRA", "AUS", "DEN", "TUN",
        "ESP", "CRC", "GER", "JPN", "BEL", "CAN", "MAR", "CRO",
        "BRA", "SRB", "SUI", "CMR", "POR", "GHA", "URU", "KOR",
    },
}

# ─────────────────────────────────────────────────────────────────────────────
# SECCIÓN 2 — Diccionario ISO y helpers de normalización
# ─────────────────────────────────────────────────────────────────────────────

_NAME_TO_ISO: dict[str, str] = {
    # América del Sur
    "Argentina": "ARG", "Brazil": "BRA", "Brasil": "BRA",
    "Colombia": "COL", "Uruguay": "URU", "Chile": "CHI",
    "Ecuador": "ECU", "Peru": "PER", "Perú": "PER",
    "Paraguay": "PAR", "Bolivia": "BOL", "Venezuela": "VEN",
    # América del Norte / Central / Caribe
    "Mexico": "MEX", "México": "MEX", "United States": "USA",
    "USA": "USA", "Canada": "CAN", "Costa Rica": "CRC",
    "Honduras": "HON", "Panama": "PAN", "Panamá": "PAN",
    "Jamaica": "JAM", "El Salvador": "SLV",
    "Trinidad and Tobago": "TTO", "Trinidad & Tobago": "TTO",
    "Haiti": "HAI", "Cuba": "CUB", "Guatemala": "GUA",
    # Europa
    "Germany": "GER", "France": "FRA", "Spain": "ESP",
    "England": "ENG", "Italy": "ITA", "Netherlands": "NED",
    "Portugal": "POR", "Belgium": "BEL", "Croatia": "CRO",
    "Poland": "POL", "Switzerland": "SUI", "Sweden": "SWE",
    "Denmark": "DEN", "Austria": "AUT", "Czech Republic": "CZE",
    "Czechia": "CZE", "Serbia": "SRB", "Hungary": "HUN",
    "Ukraine": "UKR", "Russia": "RUS", "Slovakia": "SVK",
    "Slovenia": "SVN", "Romania": "ROU", "Greece": "GRE",
    "Turkey": "TUR", "Scotland": "SCO", "Wales": "WAL",
    "Northern Ireland": "NIR", "Albania": "ALB",
    "Bosnia & Herz.": "BIH", "Bosnia and Herzegovina": "BIH",
    "Bosnia-Herzegovina": "BIH", "North Macedonia": "MKD",
    "Montenegro": "MNE", "Iceland": "ISL", "Finland": "FIN",
    "Norway": "NOR", "Republic of Ireland": "IRL", "Ireland": "IRL",
    "Latvia": "LVA", "Lithuania": "LTU", "Estonia": "EST",
    "Belarus": "BLR", "Georgia": "GEO", "Armenia": "ARM",
    "Azerbaijan": "AZE", "Moldova": "MDA", "Kosovo": "XKX",
    "Luxembourg": "LUX", "Liechtenstein": "LIE", "San Marino": "SMR",
    "Andorra": "AND", "Malta": "MLT", "Faroe Islands": "FRO",
    "Gibraltar": "GIB", "Bulgaria": "BUL", "Israel": "ISR",
    # África
    "Morocco": "MAR", "Senegal": "SEN", "Ghana": "GHA",
    "Nigeria": "NGA", "Cameroon": "CMR", "Tunisia": "TUN",
    "Egypt": "EGY", "Algeria": "ALG", "Ivory Coast": "CIV",
    "Côte d'Ivoire": "CIV", "South Africa": "RSA", "Mali": "MLI",
    "Guinea": "GUI", "Zambia": "ZAM", "Zimbabwe": "ZIM",
    "Uganda": "UGA", "Kenya": "KEN", "Burkina Faso": "BFA",
    "Mozambique": "MOZ", "DR Congo": "COD", "Cape Verde": "CPV",
    "Gabon": "GAB", "Benin": "BEN", "Tanzania": "TAN",
    "Mauritania": "MTN", "Ethiopia": "ETH", "Angola": "ANG",
    "Togo": "TOG", "Rwanda": "RWA", "Libya": "LBA",
    "Sierra Leone": "SLE", "Niger": "NIG", "Sudan": "SUD",
    "Malawi": "MWI", "Namibia": "NAM", "Comoros": "COM",
    "Equatorial Guinea": "EQG", "Congo": "CGO",
    # Asia
    "Japan": "JPN", "South Korea": "KOR", "Korea Republic": "KOR",
    "Iran": "IRN", "IR Iran": "IRN", "Saudi Arabia": "KSA",
    "Australia": "AUS", "Qatar": "QAT",
    "United Arab Emirates": "UAE", "China": "CHN", "China PR": "CHN",
    "Iraq": "IRQ", "Uzbekistan": "UZB", "Indonesia": "IDN",
    "Vietnam": "VIE", "Thailand": "THA", "Jordan": "JOR",
    "Oman": "OMA", "Bahrain": "BHR", "Kuwait": "KUW",
    "Palestine": "PLE", "Philippines": "PHI", "India": "IND",
    "Kyrgyzstan": "KGZ", "Tajikistan": "TJK", "Lebanon": "LBN",
    "Syria": "SYR", "Myanmar": "MYA", "Turkmenistan": "TKM",
    "North Korea": "PRK", "DPR Korea": "PRK",
    # Oceanía
    "New Zealand": "NZL", "Fiji": "FIJ",
    "Papua New Guinea": "PNG", "Tahiti": "TAH",
    "New Caledonia": "NCL", "Solomon Islands": "SOL", "Vanuatu": "VAN",
    # Passthrough ISO-3
    **{c: c for c in [
        "ARG","BRA","COL","URU","CHI","ECU","PER","PAR","BOL","VEN",
        "MEX","USA","CAN","CRC","HON","PAN","JAM","SLV","TTO",
        "GER","FRA","ESP","ENG","ITA","NED","POR","BEL","CRO","POL",
        "SUI","SWE","DEN","AUT","CZE","SRB","HUN","UKR","RUS","SVK",
        "SVN","ROU","GRE","TUR","SCO","WAL","NIR","ALB","BIH","MKD",
        "MNE","ISL","FIN","NOR","IRL","LVA","LTU","EST","BLR","GEO",
        "ARM","AZE","MDA","MAR","SEN","GHA","NGA","CMR","TUN","EGY",
        "ALG","CIV","RSA","MLI","JPN","KOR","IRN","KSA","AUS","QAT",
        "UAE","CHN","IRQ","UZB","NZL",
    ]},
}

_STAGE_MAP: dict[str, str] = {
    "Group Stage": "Group Stage", "Group stage": "Group Stage",
    "Round of 32": "Round of 32", "Round of 16": "Round of 16",
    "Last 16": "Round of 16",
    "Quarter-finals": "Quarter-finals", "Quarter-Finals": "Quarter-finals",
    "Semi-finals": "Semi-finals", "Semi-Finals": "Semi-finals",
    "Final": "Final", "3rd Place": "Third Place", "Third Place": "Third Place",
    "WC Qualifying": "WC Qualifying",
}


def to_iso(name: str) -> str:
    """
    Convierte un nombre de selección a su código ISO Alpha-3 canónico.
    Lanza ValueError si no existe mapeo, forzando a extender _NAME_TO_ISO.
    """
    clean = str(name).strip()
    if clean in _NAME_TO_ISO:
        return _NAME_TO_ISO[clean]
    lower_map = {k.lower(): v for k, v in _NAME_TO_ISO.items()}
    if clean.lower() in lower_map:
        return lower_map[clean.lower()]
    raise ValueError(f"Sin mapeo ISO para: '{clean}'. Agregar a _NAME_TO_ISO.")


def to_stage(raw: str) -> str:
    """Normaliza la cadena de fase FBref al valor canónico del esquema."""
    clean = str(raw).strip()
    if clean in _STAGE_MAP:
        return _STAGE_MAP[clean]
    cl = clean.lower()
    if "group"   in cl:              return "Group Stage"
    if "32"      in cl:              return "Round of 32"
    if "16"      in cl:              return "Round of 16"
    if "quarter" in cl:              return "Quarter-finals"
    if "semi"    in cl:              return "Semi-finals"
    if "third"   in cl or "3rd" in cl: return "Third Place"
    if "final"   in cl:              return "Final"
    raise ValueError(f"Sin mapeo de fase para: '{clean}'. Agregar a _STAGE_MAP.")


def make_match_id(match_date: str, home_iso: str, away_iso: str) -> str:
    """
    Genera un identificador SHA-12 determinista para un partido.
    El mismo partido produce siempre el mismo ID, garantizando idempotencia.
    """
    raw = f"{match_date}_{home_iso}_{away_iso}"
    return hashlib.sha256(raw.encode()).hexdigest()[:12].upper()


def safe_float(v) -> Optional[float]:
    try:
        f = float(v)
        return None if pd.isna(f) else round(f, 4)
    except (TypeError, ValueError):
        return None


def safe_int(v) -> Optional[int]:
    try:
        f = float(v)
        return None if pd.isna(f) else int(f)
    except (TypeError, ValueError):
        return None


# ─────────────────────────────────────────────────────────────────────────────
# SECCIÓN 3 — DDL y creación del esquema SQLite
# ─────────────────────────────────────────────────────────────────────────────

_DDL_ELO_RATINGS = """
CREATE TABLE IF NOT EXISTS elo_ratings (
    team_iso        VARCHAR(3)  NOT NULL,
    evaluation_date DATE        NOT NULL,
    elo_rating      INTEGER     NOT NULL,
    elo_rank        INTEGER,
    PRIMARY KEY (team_iso, evaluation_date)
);
"""

_DDL_MATCH_RESULTS = """
CREATE TABLE IF NOT EXISTS match_results (
    match_id        VARCHAR(50) NOT NULL PRIMARY KEY,
    match_date      DATE        NOT NULL,
    home_team_iso   VARCHAR(3)  NOT NULL,
    away_team_iso   VARCHAR(3)  NOT NULL,
    home_score      INTEGER     NOT NULL,
    away_score      INTEGER     NOT NULL,
    tournament      VARCHAR(40) NOT NULL,
    stage           VARCHAR(20) NOT NULL,
    FOREIGN KEY (home_team_iso) REFERENCES elo_ratings(team_iso),
    FOREIGN KEY (away_team_iso) REFERENCES elo_ratings(team_iso)
);
"""

_DDL_MATCH_STATS = """
CREATE TABLE IF NOT EXISTS match_stats (
    match_id        VARCHAR(50) NOT NULL,
    team_iso        VARCHAR(3)  NOT NULL,
    opponent_iso    VARCHAR(3)  NOT NULL,
    xg              NUMERIC(4,2),
    xga             NUMERIC(4,2),
    possession      NUMERIC(4,1),
    ppda            NUMERIC(4,2),
    shots           INTEGER,
    shots_on_target INTEGER,
    PRIMARY KEY (match_id, team_iso),
    FOREIGN KEY (match_id)     REFERENCES match_results(match_id),
    FOREIGN KEY (team_iso)     REFERENCES elo_ratings(team_iso),
    FOREIGN KEY (opponent_iso) REFERENCES elo_ratings(team_iso)
);
"""


def create_schema(db_path: Path) -> sqlite3.Connection:
    """
    Abre (o crea) la base de datos SQLite y aplica el DDL completo
    de forma idempotente (CREATE TABLE IF NOT EXISTS).

    Parámetros
    ----------
    db_path : Path
        Ruta al archivo .db.

    Retorna
    -------
    sqlite3.Connection abierta y lista para usar.
    """
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA foreign_keys=ON;")
    for ddl in (_DDL_ELO_RATINGS, _DDL_MATCH_RESULTS, _DDL_MATCH_STATS):
        conn.executescript(ddl)
    conn.commit()
    log.info("Schema verificado en '%s'.", db_path)
    return conn


# ─────────────────────────────────────────────────────────────────────────────
# SECCIÓN 4 — Helpers internos de soccerdata / FBref
# ─────────────────────────────────────────────────────────────────────────────

def _flatten_columns(df: pd.DataFrame) -> pd.DataFrame:
    """
    FBref entrega MultiIndex de columnas (categoría, métrica).
    Aplana al nivel más profundo y normaliza a snake_case.
    """
    if isinstance(df.columns, pd.MultiIndex):
        df.columns = df.columns.get_level_values(-1)
    df.columns = (
        df.columns.astype(str)
        .str.strip().str.lower()
        .str.replace(r"\s+", "_", regex=True)
        .str.replace(r"[^\w]", "_", regex=True)
    )
    return df


def _normalize_schedule(df: pd.DataFrame) -> pd.DataFrame:
    """
    Toma el DataFrame crudo de read_schedule() y lo normaliza a columnas
    estándar: date, home, away, home_score, away_score, round.
    Maneja las distintas convenciones de nombres de columna entre versiones
    de soccerdata y tipos de competición (score combinado vs. separado).
    """
    df = _flatten_columns(df.reset_index())

    aliases: dict[str, list[str]] = {
        "date":       ["date", "match_date"],
        "home":       ["home_team", "home", "squad"],
        "away":       ["away_team", "away", "opponent"],
        "home_score": ["home_goals", "home_score", "score_home", "gf"],
        "away_score": ["away_goals", "away_score", "score_away", "ga"],
        "round":      ["round", "stage", "phase", "round_"],
    }

    result = pd.DataFrame()
    cols   = list(df.columns)

    for target, candidates in aliases.items():
        for c in candidates:
            if c in cols:
                result[target] = df[c]
                break

    # Parsear score combinado "X–Y" o "X-Y" cuando no hay columnas separadas
    if "home_score" not in result.columns or "away_score" not in result.columns:
        for sc in ["score", "result", "ft", "score_"]:
            if sc in cols:
                split = df[sc].astype(str).str.extract(r"(\d+)[–\-](\d+)")
                result["home_score"] = pd.to_numeric(split[0], errors="coerce")
                result["away_score"] = pd.to_numeric(split[1], errors="coerce")
                break

    result = result.dropna(subset=["date", "home", "away"]).copy()
    result = result.dropna(subset=["home_score", "away_score"]).copy()
    result["date"] = pd.to_datetime(result["date"], errors="coerce").dt.strftime("%Y-%m-%d")
    result = result.dropna(subset=["date"])

    if "round" not in result.columns:
        result["round"] = "Group Stage"

    return result



def rename_fbref_columns(df: pd.DataFrame) -> pd.DataFrame:
    """
    Asigna nombres semánticos, descriptivos y consistentes a las columnas 
    de un DataFrame de estadísticas proveniente de FBref.
    
    Garantiza la compatibilidad con el pipeline principal al incluir las claves 
    esperadas: 'xg', 'xga', 'poss', 'sh', 'sot'.
    
    Parameters:
    -----------
    df : pd.DataFrame
        El DataFrame original sin nombres de columnas adecuados (o con índices numéricos).
        
    Returns:
    --------
    pd.DataFrame
        Un nuevo DataFrame con las columnas correctamente renombradas.
    """
    # Si el DataFrame está vacío, se retorna tal cual para evitar errores en el flujo
    if df.empty:
        return df.copy()
        
    # Copiar el DataFrame para evitar mutar el objeto original (SettingWithCopyWarning)
    df_renamed = df.copy()
    
    column_names = [
        "match_id_raw",       # 0: Posible ID interno o índice descartable 
        "season",             # 1: Año / Temporada de la competición
        "team_name",          # 2: Nombre del equipo analizado
        "match_slug",         # 3: Cadena descriptiva 'Fecha Equipo-Rival'
        "date",               # 4: Fecha del encuentro
        "round",              # 5: Round tournament (Group, R16, QF, SF, Final)
        "day_of_week",        # 6: Día de la semana abreviado
        "venue",              # 7: Localía (Home / Away)
        "result",             # 8: Resultado del partido para el equipo (W, D, L)
        "goals_for",          # 9: Goles anotados en el marcador
        "goals_against",      # 10: Goles recibidos en el marcador
        "opponent",           # 11: Nombre del rival
        "gls",                # 12: Goles (Estadística de jugador/equipo en la sección)
        "sh",                 # 13: Tiros totales -> Mapea directo a srow.get("sh")
        "sot",                # 14: Tiros al arco -> Mapea directo a srow.get("sot")
        "sot_per_shot",       # 15: Porcentaje de tiros al arco (SoT / Sh)
        "goals_per_shot",     # 16: g_sh (Goles / Tiros)
        "goals_per_sot",      # 17: g_sot (Goles / Tiros al arco)
        "pk",                 # 18: Penales anotados
        "pkatt",              # 19: Penales ejecutados
        "time",               # 20: Hora de inicio del juego
        "match_report_url"    # 21: Enlace directo al informe en FBref
    ]
    

    df_renamed.columns = column_names
        
    # --- Soporte para xG, xGA y Possession ---
    # Nota: Los partidos de Clasificatorias Sudamericanas de 2020 (WCQ) a menudo NO cuentan 
    # con datos de xG y Posesión en la tabla básica de FBref (por limitaciones de Opta en esa época). 
    # Para evitar que 'srow.get()' devuelva un KeyError, nos aseguramos de que existan estas columnas.
    # Ademas se agrega una columna 'comp' para identificar si el partido es WC o WCQ.

    if "comp" not in df_renamed.columns:
        df_renamed["comp"] = np.nan # Torneo (Ej: WCQ - CONMEBOL o WC)

    if "poss" not in df_renamed.columns:
        df_renamed["poss"] = np.nan # Porcentaje de posesión de balón
    
    if "xg" not in df_renamed.columns:
        df_renamed["xg"] = np.nan   # Goles esperados a favor
        
    if "xga" not in df_renamed.columns:
        # En FBref, xGA (Expected Goals Against) suele ser el xG del rival del partido
        df_renamed["xga"] = np.nan  # Goles esperados en contra
        
    if "poss" not in df_renamed.columns:
        df_renamed["poss"] = np.nan # Porcentaje de posesión de balón
        
    return df_renamed


def _build_stats_lookup(df_stats_raw: pd.DataFrame) -> dict[str, dict]:
    """
    Construye un diccionario {team_name_raw: row_dict} desde df_stats_raw
    para búsquedas O(1) en lugar de filtrar el DataFrame en cada iteración.
    Soporta tanto el esquema nuevo (team_name) como los anteriores (team, squad).
    """
    lookup: dict[str, dict] = {}
    if df_stats_raw.empty:
        return lookup
    # "team_name" es la columna canónica del nuevo esquema (post rename_fbref_columns).
    # Los alias "team" y "squad" se mantienen como fallback para compatibilidad.
    for col in ["team_name", "team", "squad"]:
        if col in df_stats_raw.columns:
            for _, row in df_stats_raw.iterrows():
                key = str(row[col]).strip()
                lookup[key] = row.to_dict()
            break
    return lookup


def _find_stats(
    lookup: dict[str, dict],
    team_raw: str,
) -> dict:
    """Retorna la fila de stats del equipo desde el lookup; dict vacío si no existe."""
    return lookup.get(team_raw.strip(), {})


def _build_stats_pair(
    match_id:    str,
    home_iso:    str,
    away_iso:    str,
    home_raw:    str,
    away_raw:    str,
    lookup:      dict[str, dict],
) -> list[dict]:
    """
    Construye las 2 filas de match_stats para un partido:
      Fila 1: perspectiva del equipo home (xga = xg del rival)
      Fila 2: perspectiva del equipo away (xga = xg del rival)
    """
    h = _find_stats(lookup, home_raw)
    a = _find_stats(lookup, away_raw)

    # El nuevo esquema (post rename_fbref_columns) usa nombres canónicos:
    #   xg, xga, poss, sh, sot — sin alias alternativos.
    return [
        {
            "match_id":        match_id,
            "team_iso":        home_iso,
            "opponent_iso":    away_iso,
            "xg":              safe_float(h.get("xg")),
            "xga":             safe_float(a.get("xg")),   # xga home = xg del rival
            "possession":      safe_float(h.get("poss")),
            "ppda":            None,
            "shots":           safe_int(h.get("sh")),
            "shots_on_target": safe_int(h.get("sot")),
        },
        {
            "match_id":        match_id,
            "team_iso":        away_iso,
            "opponent_iso":    home_iso,
            "xg":              safe_float(a.get("xg")),
            "xga":             safe_float(h.get("xg")),   # xga away = xg del rival
            "possession":      safe_float(a.get("poss")),
            "ppda":            None,
            "shots":           safe_int(a.get("sh")),
            "shots_on_target": safe_int(a.get("sot")),
        },
    ]


# ─────────────────────────────────────────────────────────────────────────────
# SECCIÓN 5 — Extracción de partidos (WC + WCQ) vía soccerdata
# ─────────────────────────────────────────────────────────────────────────────

def _fetch_fbref_stats(fbref: sd.FBref, wc_year: str, label: str) -> pd.DataFrame:
    """
    Intenta descargar read_team_match_stats(stat_type='shooting').
    Como df_stats_raw contiene TODA la temporada (WC + WCQ + amistosos),
    retornamos el DataFrame completo para que el llamador filtre por `comp`.
    """
    try:
        raw = fbref.read_team_match_stats(stat_type="shooting")
        df  = _flatten_columns(raw.reset_index())
        log.info("[%s %s] df_stats_raw: %d filas (toda la temporada).", label, wc_year, len(df))
        return df
    except Exception as exc:
        log.warning("[%s %s] Stats no disponibles: %s", label, wc_year, exc)
        return pd.DataFrame()


def extract_season(wc_year: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Extrae TODOS los partidos relevantes del ciclo de un Mundial:
      · Partidos del torneo (WC)  → stage = fase real del partido
      · Partidos de clasificación (WCQ) → stage = 'WC Qualifying'

    La fuente principal es soccerdata.FBref con la liga 'INT-World Cup',
    cuyo df_stats_raw ya contiene toda la temporada incluyendo WCQ.
    Las ligas de clasificación por confederación se usan como fuente
    complementaria para cubrir partidos ausentes en la liga principal.

    Parámetros
    ----------
    wc_year : str
        Año del Mundial ('2014', '2018', '2022').

    Retorna
    -------
    df_results : pd.DataFrame  → esquema match_results (1 fila por partido)
    df_stats   : pd.DataFrame  → esquema match_stats   (2 filas por partido)
    """
    log.info("=" * 60)
    log.info("Extrayendo ciclo Mundial %s", wc_year)
    log.info("=" * 60)

    participants    = WC_PARTICIPANTS[wc_year]
    tournament_name = WORLD_CUP_SEASONS[wc_year]
    results_rows:   list[dict] = []
    stats_rows:     list[dict] = []
    seen_ids:       set[str]   = set()

    # ── PASO A: Liga principal del Mundial (INT-World Cup) ────────────────────
    # df_stats_raw de esta liga contiene toda la temporada:
    #   WC + amistosos + WCQ de los clasificados.
    # Clasificamos cada fila por su columna `comp`.
    log.info("[WC %s] Descargando INT-World Cup...", wc_year)
    try:
        fbref_wc = sd.FBref(leagues=SD_WC_LEAGUE, seasons=wc_year)
        df_sched_wc = _normalize_schedule(fbref_wc.read_schedule())
    except Exception as exc:
        df_sched_wc = pd.DataFrame()

    df_stats_raw = _fetch_fbref_stats(fbref_wc, wc_year, "WC") \
        if not df_sched_wc.empty else pd.DataFrame()
    df_stats_full = rename_fbref_columns(df_stats_raw)
    df_stats_full["comp"] = df_stats_full["round"].apply(lambda c: "WC" if c.lower() in _WC_COMP_KEYWORDS else (None if c.lower() in _FRIENDLY_COMP_KEYWORDS else "WCQ"))

    # Separar stats_full en WC y WCQ según columna `comp`
    if not df_stats_full.empty and "comp" in df_stats_full.columns:
        _wc_mask  = df_stats_full["comp"].apply(lambda c: c == "WC")
        _wcq_mask = df_stats_full["comp"].apply(lambda c: c == "WCQ")
        df_stats_wc_only  = df_stats_full[_wc_mask].copy()
        df_stats_wcq_only = df_stats_full[_wcq_mask].copy()
    else:
        df_stats_wc_only  = pd.DataFrame().reset_index()
        df_stats_wcq_only = pd.DataFrame().reset_index()
    df_stats_wc_only.reset_index(drop=True, inplace=True)
    df_stats_wcq_only.reset_index(drop=True, inplace=True)

    # Procesar partidos del schedule WC
    lookup_wc = _build_stats_lookup(df_stats_wc_only)

    for _, row in df_sched_wc.iterrows():
        try:
            home_iso = to_iso(str(row["home"]))
            away_iso = to_iso(str(row["away"]))
        except ValueError as exc:
            log.warning("[WC %s] %s — partido omitido.", wc_year, exc)
            continue

        match_date = row["date"]
        home_score = safe_int(row["home_score"])
        away_score = safe_int(row["away_score"])
        if home_score is None or away_score is None:
            continue

        try:
            stage = to_stage(str(row.get("round", "Group Stage")))
        except ValueError:
            stage = "Group Stage"

        match_id = make_match_id(match_date, home_iso, away_iso)
        if match_id in seen_ids:
            continue
        seen_ids.add(match_id)

        results_rows.append({
            "match_id":      match_id,
            "match_date":    match_date,
            "home_team_iso": home_iso,
            "away_team_iso": away_iso,
            "home_score":    home_score,
            "away_score":    away_score,
            "tournament":    tournament_name,
            "stage":         stage,
        })
        stats_rows.extend(_build_stats_pair(
            match_id, home_iso, away_iso,
            str(row["home"]).strip(), str(row["away"]).strip(),
            lookup_wc,
        ))

    log.info("[WC %s] %d partidos del torneo procesados.", wc_year, len(results_rows))

    # ── PASO B: Partidos WCQ desde df_stats_full (liga INT-World Cup) ─────────
    # df_stats_wcq_only contiene partidos de WCQ de los clasificados
    # que FBref incluyó en la temporada del Mundial.
    # Extraemos results de aquí cuando tengamos columnas suficientes.
    # ── PASO B: Partidos WCQ desde df_stats_wcq_only ─────────────────────────
    # Columnas del nuevo esquema (post rename_fbref_columns):
    #   team_name, opponent, goals_for, goals_against, venue, xg, xga, poss, sh, sot
    wcq_from_stats = 0
    if not df_stats_wcq_only.empty:
        required = {"date", "team_name", "opponent", "goals_for", "goals_against"}
        available = set(df_stats_wcq_only.columns)
        if required.issubset(available):
            for _, srow in df_stats_wcq_only.iterrows():
                try:
                    team_iso = to_iso(str(srow["team_name"]))
                    opp_iso  = to_iso(str(srow["opponent"]))
                except ValueError:
                    continue

                # Solo conservar si al menos uno clasificó
                if team_iso not in participants and opp_iso not in participants:
                    continue

                match_date = pd.to_datetime(
                    str(srow.get("date", "")), errors="coerce"
                )
                if pd.isna(match_date):
                    continue
                match_date = match_date.strftime("%Y-%m-%d")

                gf = safe_int(srow.get("goals_for"))
                ga = safe_int(srow.get("goals_against"))
                if gf is None or ga is None:
                    continue

                # venue para determinar home/away
                venue = str(srow.get("venue", "Home")).strip().lower()
                if venue in ("home", "neutral", "n"):
                    home_iso, away_iso = team_iso, opp_iso
                    home_score, away_score = gf, ga
                else:
                    home_iso, away_iso = opp_iso, team_iso
                    home_score, away_score = ga, gf

                match_id = make_match_id(match_date, home_iso, away_iso)
                if match_id in seen_ids:
                    continue
                seen_ids.add(match_id)
                wcq_from_stats += 1

                results_rows.append({
                    "match_id":      match_id,
                    "match_date":    match_date,
                    "home_team_iso": home_iso,
                    "away_team_iso": away_iso,
                    "home_score":    home_score,
                    "away_score":    away_score,
                    "tournament":    f"{wc_year} WC Qualifying",
                    "stage":         "WC Qualifying",
                })
                stats_rows.append({
                    "match_id":        match_id,
                    "team_iso":        team_iso,
                    "opponent_iso":    opp_iso,
                    "xg":              safe_float(srow.get("xg")),
                    "xga":             safe_float(srow.get("xga")),
                    "possession":      safe_float(srow.get("poss")),
                    "ppda":            None,
                    "shots":           safe_int(srow.get("sh")),
                    "shots_on_target": safe_int(srow.get("sot")),
                })
        else:
            missing = required - available
            log.warning(
                "[WCQ %s] Columnas requeridas ausentes en df_stats_wcq_only: %s",
                wc_year, missing,
            )

        log.info(
            "[WCQ %s] %d partidos WCQ extraídos desde df_stats_full.",
            wc_year, wcq_from_stats,
        )

    # ── Consolidar DataFrames ─────────────────────────────────────────────────
    df_results = (
        pd.DataFrame(results_rows)
        .drop_duplicates(subset=["match_id"])
        .reset_index(drop=True)
    ) if results_rows else pd.DataFrame()

    df_stats = (
        pd.DataFrame(stats_rows)
        .drop_duplicates(subset=["match_id", "team_iso"])
        .reset_index(drop=True)
    ) if stats_rows else pd.DataFrame()

    log.info(
        "[%s] TOTAL FINAL: %d partidos únicos | %d filas de stats.",
        wc_year, len(df_results), len(df_stats),
    )
    return df_results, df_stats


# ─────────────────────────────────────────────────────────────────────────────
# SECCIÓN 6 — Ratings Elo históricos (eloratings.net)
#
# MÉTODO: TSV por selección.
# eloratings.net expone el historial completo de cada selección como un
# archivo TSV en la URL:  https://www.eloratings.net/{NombrePaís}.tsv
# Cada fila representa un partido con el Elo resultante de ambos equipos.
#
# MODELO DE CACHÉ: 1 request por selección (no por fecha).
# El TSV completo de un equipo se descarga una sola vez y se almacena en
# _elo_team_cache[team_name_elo]. Las consultas posteriores por fecha
# filtran localmente sobre ese DataFrame ya descargado.
#
# RESOLUCIÓN DE ELO EN FECHA:
# El TSV entrega `home_elo_after` / `away_elo_after` (Elo post-partido).
# Para obtener el Elo de un equipo en una fecha dada, buscamos el último
# partido disputado por ese equipo en o antes de esa fecha y tomamos el
# Elo resultante (`home_elo_after` si jugó como local, `away_elo_after`
# si jugó como visitante). Esto representa su fuerza real en ese momento.
# ─────────────────────────────────────────────────────────────────────────────

_ELO_TSV_URL   = "https://www.eloratings.net/{team_name}.tsv"
_ELO_TSV_COLS  = [
    "year", "month", "day",
    "home_team", "away_team",
    "home_score", "away_score",
    "tournament", "host_country",
    "elo_change",
    "home_elo_after", "away_elo_after",
    "home_rank_change", "away_rank_change",
    "home_rank_after", "away_rank_after",
]
_ELO_DELAY = 2.0

# Caché por nombre de equipo (como aparece en eloratings.net):
# { "Argentina": pd.DataFrame(historial completo) }
_elo_team_cache: dict[str, pd.DataFrame] = {}

# Mapa ISO-3 → nombre usado en las URLs de eloratings.net.
# Solo se necesitan los casos donde el nombre difiere del nombre inglés estándar.
_ISO_TO_ELO_NAME: dict[str, str] = {
    "GER": "Germany",
    "ENG": "England",
    "USA": "United_States",
    "KOR": "South_Korea",
    "IRN": "Iran",
    "KSA": "Saudi_Arabia",
    "CIV": "Ivory_Coast",
    "CRC": "Costa_Rica",
    "BIH": "Bosnia_and_Herzegovina",
    "NED": "Netherlands",
    "SUI": "Switzerland",
    "CHI": "Chile",
    "CRO": "Croatia",
    "SEN": "Senegal",
    "CMR": "Cameroon",
    "NGA": "Nigeria",
    "GHA": "Ghana",
    "MAR": "Morocco",
    "TUN": "Tunisia",
    "ALG": "Algeria",
    "EGY": "Egypt",
    "RSA": "South_Africa",
    "WAL": "Wales",
    "SCO": "Scotland",
    "NIR": "Northern_Ireland",
    "HON": "Honduras",
    "SLV": "El_Salvador",
    "TTO": "Trinidad_and_Tobago",
    "CAN": "Canada",
    "PAN": "Panama",
    "CRC": "Costa_Rica",
    "JAM": "Jamaica",
    "QAT": "Qatar",
    "UAE": "United_Arab_Emirates",
    "CHN": "China_PR",
    "PRK": "North_Korea",
    "MKD": "North_Macedonia",
}


def _iso_to_elo_team_name(team_iso: str) -> str:
    """
    Convierte un código ISO-3 al nombre de equipo usado en las URLs TSV
    de eloratings.net (ej. 'ARG' → 'Argentina', 'USA' → 'United_States').
    Usa el mapa explícito para casos especiales; para el resto construye
    el nombre buscando en _NAME_TO_ISO la clave cuyo valor coincida con el ISO.
    """
    if team_iso in _ISO_TO_ELO_NAME:
        return _ISO_TO_ELO_NAME[team_iso]

    # Búsqueda inversa en el diccionario _NAME_TO_ISO: encontrar el nombre
    # más corto que mapee a este ISO (evita aliases duplicados)
    candidates = [
        name for name, iso in _NAME_TO_ISO.items()
        if iso == team_iso and len(name) > 3   # excluir passthrough ISO
    ]
    if not candidates:
        raise ValueError(
            f"No se encontró nombre eloratings.net para ISO '{team_iso}'. "
            "Agregar entrada a _ISO_TO_ELO_NAME."
        )
    # Preferir el nombre más corto (generalmente el más canónico)
    name = min(candidates, key=len)
    return name.replace(" ", "_")


def _fetch_elo_tsv(team_iso: str) -> pd.DataFrame:
    """
    Descarga el historial completo de partidos de una selección desde
    eloratings.net en formato TSV y lo retorna como DataFrame con la
    columna `evaluation_date` construida a partir de year/month/day.

    El resultado se almacena en _elo_team_cache[team_iso] para evitar
    descargas repetidas del mismo equipo.

    Parámetros
    ----------
    team_iso : str
        Código ISO-3 de la selección (ej. 'ARG').

    Retorna
    -------
    pd.DataFrame con columnas de _ELO_TSV_COLS + 'evaluation_date' (date string
    'YYYY-MM-DD') + 'team_role' ('home' | 'away') relativo al equipo consultado.
    DataFrame vacío si la descarga falla.
    """
    if team_iso in _elo_team_cache:
        return _elo_team_cache[team_iso]

    try:
        team_name = _iso_to_elo_team_name(team_iso)
    except ValueError as exc:
        log.warning("[Elo TSV] %s", exc)
        _elo_team_cache[team_iso] = pd.DataFrame()
        return pd.DataFrame()

    url = _ELO_TSV_URL.format(team_name=team_name)
    log.info("[Elo TSV] Descargando historial de %s desde %s", team_iso, url)

    try:
        df = pd.read_csv(url, sep="\t", header=None, names=_ELO_TSV_COLS)
    except Exception as exc:
        log.warning("[Elo TSV] Descarga fallida para %s: %s", team_iso, exc)
        _elo_team_cache[team_iso] = pd.DataFrame()
        return pd.DataFrame()

    # Construir evaluation_date como string 'YYYY-MM-DD'
    # Los valores de month/day pueden ser 0 en entradas con fecha incompleta;
    # los reemplazamos por 1 para evitar errores de parsing.
    df["year"]  = pd.to_numeric(df["year"],  errors="coerce").fillna(1900).astype(int)
    df["month"] = pd.to_numeric(df["month"], errors="coerce").fillna(1).astype(int)
    df["day"]   = pd.to_numeric(df["day"],   errors="coerce").fillna(1).astype(int)
    df["month"] = df["month"].clip(lower=1, upper=12)
    df["day"]   = df["day"].clip(lower=1, upper=31)

    df["evaluation_date"] = pd.to_datetime(
        df[["year", "month", "day"]].rename(
            columns={"year": "year", "month": "month", "day": "day"}
        ),
        errors="coerce",
    ).dt.strftime("%Y-%m-%d")

    df = df.dropna(subset=["evaluation_date"])

    # Identificar el rol del equipo consultado en cada partido
    # (home_team / away_team contienen el nombre tal como aparece en el TSV)
    df["team_elo_after"] = df.apply(
        lambda r: r["home_elo_after"]
        if str(r["home_team"]).strip().replace(" ", "_") == team_name
        else r["away_elo_after"],
        axis=1,
    )
    df["team_rank_after"] = df.apply(
        lambda r: r["home_rank_after"]
        if str(r["home_team"]).strip().replace(" ", "_") == team_name
        else r["away_rank_after"],
        axis=1,
    )

    # Ordenar cronológicamente para que los filtros por fecha sean eficientes
    df = df.sort_values("evaluation_date").reset_index(drop=True)

    time.sleep(_ELO_DELAY)
    _elo_team_cache[team_iso] = df
    log.info("[Elo TSV] %s: %d partidos históricos cargados.", team_iso, len(df))
    return df


def get_elo(
    team_iso: str,
    date_str: str,
    default_rating: int = 1500,
) -> dict:
    """
    Devuelve el registro Elo de una selección en una fecha específica.

    Busca en el historial TSV del equipo el último partido disputado
    en o antes de `date_str` y retorna el Elo resultante (`*_elo_after`)
    de ese partido, que representa la fuerza del equipo en esa fecha.

    Parámetros
    ----------
    team_iso       : str   — Código ISO-3 de la selección.
    date_str       : str   — Fecha en formato 'YYYY-MM-DD'.
    default_rating : int   — Rating de fallback si no hay datos históricos.

    Retorna
    -------
    dict con claves: team_iso, evaluation_date, elo_rating, elo_rank.
    """
    df = _fetch_elo_tsv(team_iso)

    if not df.empty:
        # Filtrar partidos en o antes de la fecha solicitada
        mask = df["evaluation_date"] <= date_str
        prior = df[mask]

        if not prior.empty:
            last = prior.iloc[-1]   # último partido antes de la fecha
            elo_rating  = safe_int(last["team_elo_after"])
            elo_rank    = safe_int(last["team_rank_after"])
            return {
                "team_iso":        team_iso,
                "evaluation_date": date_str,
                "elo_rating":      elo_rating if elo_rating is not None else default_rating,
                "elo_rank":        elo_rank,
            }

    log.warning(
        "[Elo TSV] Sin datos históricos para %s @ %s. Default: %d.",
        team_iso, date_str, default_rating,
    )
    return {
        "team_iso":        team_iso,
        "evaluation_date": date_str,
        "elo_rating":      default_rating,
        "elo_rank":        None,
    }


def build_elo_records(
    df_results:     pd.DataFrame,
    wc_year:        str,
    fallback_csv:   Optional[Path] = None,
) -> pd.DataFrame:
    """
    Genera todos los registros Elo necesarios para los partidos del dataset,
    descargando el historial TSV de cada selección participante una sola vez.

    Parámetros
    ----------
    df_results  : pd.DataFrame
        DataFrame con columnas match_date, home_team_iso, away_team_iso.
        Se usa para determinar qué equipos y fechas necesitan rating.
    wc_year     : str
        Año del Mundial ('2014', '2018', '2022'). Se usa para pre-cargar
        los TSV de todos los participantes confirmados del torneo,
        garantizando cobertura incluso si algún equipo no aparece en
        df_results por datos incompletos.
    fallback_csv : Path | None
        CSV estático opcional. Si se especifica y existe, se usa como
        fallback para equipos cuyo TSV falle o no tenga datos suficientes.
        Formato esperado: columnas team_iso, evaluation_date, elo_rating, elo_rank.

    Retorna
    -------
    pd.DataFrame con columnas: team_iso, evaluation_date, elo_rating, elo_rank.
    Contiene exactamente 1 fila por par (team_iso, match_date) presente
    en df_results.
    """
    if df_results.empty:
        return pd.DataFrame()

    # Unión de equipos: los del dataset + todos los participantes confirmados
    # del Mundial (cubre equipos con pocos partidos en df_results)
    teams_in_results: set[str] = (
        set(df_results["home_team_iso"].unique()) |
        set(df_results["away_team_iso"].unique())
    )
    teams_to_prefetch = teams_in_results | WC_PARTICIPANTS.get(wc_year, set())

    log.info(
        "[Elo TSV] Pre-cargando historial de %d selecciones para el Mundial %s...",
        len(teams_to_prefetch), wc_year,
    )

    # Pre-fetch: 1 request TSV por equipo (carga en caché)
    for iso in sorted(teams_to_prefetch):
        _fetch_elo_tsv(iso)

    # Construir los pares (team_iso, match_date) que necesitan registro
    pairs: set[tuple[str, str]] = set()
    for _, r in df_results.iterrows():
        pairs.add((r["home_team_iso"], r["match_date"]))
        pairs.add((r["away_team_iso"], r["match_date"]))

    log.info("[Elo TSV] Resolviendo %d pares (equipo, fecha)...", len(pairs))

    records: list[dict] = []
    fallback_df: Optional[pd.DataFrame] = None

    if fallback_csv and Path(fallback_csv).exists():
        try:
            fallback_df = pd.read_csv(fallback_csv, dtype=str)
        except Exception as exc:
            log.warning("[Elo TSV] No se pudo leer CSV fallback: %s", exc)

    for team_iso, date_str in sorted(pairs):
        record = get_elo(team_iso, date_str)

        # Si el resultado es el valor por defecto (sin datos TSV) y hay CSV fallback,
        # intentar resolverlo desde ahí antes de usar el default
        if record["elo_rating"] == 1500 and fallback_df is not None:
            try:
                mask = (
                    (fallback_df["team_iso"] == team_iso) &
                    (fallback_df["evaluation_date"] <= date_str)
                )
                sub = fallback_df[mask].sort_values("evaluation_date", ascending=False)
                if not sub.empty:
                    r = sub.iloc[0]
                    record = {
                        "team_iso":        team_iso,
                        "evaluation_date": date_str,
                        "elo_rating":      int(r["elo_rating"]),
                        "elo_rank":        int(r["elo_rank"]) if pd.notna(r.get("elo_rank")) else None,
                    }
            except Exception as exc:
                log.warning("[Elo TSV] Fallback CSV error para %s: %s", team_iso, exc)

        records.append(record)

    df_elo = (
        pd.DataFrame(records)
        .drop_duplicates(subset=["team_iso", "evaluation_date"])
        .reset_index(drop=True)
    )

    log.info("[Elo TSV] %d registros Elo generados.", len(df_elo))
    return df_elo


# ─────────────────────────────────────────────────────────────────────────────
# SECCIÓN 7 — Carga a SQLite
# ─────────────────────────────────────────────────────────────────────────────

_SQL_ELO = """
INSERT OR IGNORE INTO elo_ratings
    (team_iso, evaluation_date, elo_rating, elo_rank)
VALUES (:team_iso, :evaluation_date, :elo_rating, :elo_rank);
"""

_SQL_RESULT = """
INSERT OR IGNORE INTO match_results
    (match_id, match_date, home_team_iso, away_team_iso,
     home_score, away_score, tournament, stage)
VALUES (:match_id, :match_date, :home_team_iso, :away_team_iso,
        :home_score, :away_score, :tournament, :stage);
"""

_SQL_STATS = """
INSERT OR IGNORE INTO match_stats
    (match_id, team_iso, opponent_iso, xg, xga,
     possession, ppda, shots, shots_on_target)
VALUES (:match_id, :team_iso, :opponent_iso, :xg, :xga,
        :possession, :ppda, :shots, :shots_on_target);
"""


def _to_records(df: pd.DataFrame) -> list[dict]:
    """Convierte DataFrame a lista de dicts sanitizando NaN → None."""
    return [
        {k: (None if pd.isna(v) else v) for k, v in row.items()}
        for row in df.to_dict(orient="records")
    ]


def load_to_db(
    conn:        sqlite3.Connection,
    df_elo:      pd.DataFrame,
    df_results:  pd.DataFrame,
    df_stats:    pd.DataFrame,
) -> dict[str, int]:
    """
    Inserta los tres DataFrames en la DB respetando el orden FK:
      elo_ratings → match_results → match_stats.
    Usa INSERT OR IGNORE para garantizar idempotencia.

    Retorna
    -------
    dict con número de filas enviadas por tabla.
    """
    cur    = conn.cursor()
    counts = {}

    for df, sql, table in [
        (df_elo,     _SQL_ELO,    "elo_ratings"),
        (df_results, _SQL_RESULT, "match_results"),
        (df_stats,   _SQL_STATS,  "match_stats"),
    ]:
        if not df.empty:
            recs = _to_records(df)
            cur.executemany(sql, recs)
            conn.commit()
            counts[table] = len(recs)
            log.info("[DB] %s: %d filas enviadas.", table, len(recs))
        else:
            counts[table] = 0
            log.warning("[DB] %s: DataFrame vacío, sin cambios.", table)

    return counts


def verify_load(conn: sqlite3.Connection) -> pd.DataFrame:
    """
    Imprime un resumen de la carga: conteo por tabla y distribución
    de partidos por torneo y fase.

    Retorna el DataFrame de distribución para uso programático.
    """
    print("\n── Conteo por tabla ──────────────────────────────────────")
    for table in ("elo_ratings", "match_results", "match_stats"):
        n = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        print(f"  {table:<22} {n:>6} filas")

    df_dist = pd.read_sql_query(
        """
        SELECT tournament, stage, COUNT(*) AS partidos
        FROM   match_results
        GROUP  BY tournament, stage
        ORDER  BY tournament, stage
        """,
        conn,
    )
    print("\n── Distribución match_results (torneo / fase) ────────────")
    print(df_dist.to_string(index=False))
    return df_dist


# ─────────────────────────────────────────────────────────────────────────────
# SECCIÓN 8 — Enriquecimiento con StatsBomb (xG, xGA, Posesión)
#
# Enriquece df_stats_wc_only con métricas de evento desde StatsBomb Open Data.
# Aplica solo a partidos del Mundial 2022 (competition_id=43, season_id=106).
#
# Columnas del nuevo esquema usadas aquí: team_name, opponent, xg, xga, poss.
# ─────────────────────────────────────────────────────────────────────────────

_SB_NAME_MAP: dict[str, str] = {
    "Korea Republic":         "South Korea",
    "IR Iran":                "Iran",
    "Côte d'Ivoire":          "Ivory Coast",
    "United States":          "United States",
    "Bosnia and Herzegovina": "Bosnia and Herzegovina",
    "Saudi Arabia":           "Saudi Arabia",
    "Costa Rica":             "Costa Rica",
    "South Korea":            "South Korea",
}

_SB_COMPETITION_ID = 43
_SB_SEASON_ID      = 106


def _load_sb_matches() -> pd.DataFrame:
    """Descarga el calendario del Mundial 2022 desde StatsBomb Open Data."""
    try:
        from statsbombpy import sb
    except ImportError as exc:
        raise ImportError(
            "statsbombpy no está instalado. Ejecutar: pip install statsbombpy"
        ) from exc

    try:
        df = sb.matches(competition_id=_SB_COMPETITION_ID, season_id=_SB_SEASON_ID)
    except Exception as exc:
        raise RuntimeError(f"Error descargando matches de StatsBomb: {exc}") from exc

    log.info("[StatsBomb] %d partidos en el calendario.", len(df))
    return df


def _resolve_sb_match(
    sb_matches: pd.DataFrame,
    sb_team:    str,
    sb_opp:     str,
) -> Optional[int]:
    """Busca el match_id de StatsBomb para el par (equipo, rival) en cualquier orden."""
    mask = (
        ((sb_matches["home_team"] == sb_team) & (sb_matches["away_team"] == sb_opp)) |
        ((sb_matches["home_team"] == sb_opp)  & (sb_matches["away_team"] == sb_team))
    )
    found = sb_matches[mask]
    return int(found.iloc[0]["match_id"]) if not found.empty else None


def _compute_sb_metrics_for_match(
    match_id: int,
    sb_team:  str,
    sb_opp:   str,
) -> dict[str, dict[str, Optional[float]]]:
    """
    Descarga eventos de un partido y calcula xG, xGA y posesión para ambos
    equipos en una sola descarga.

    Retorna { sb_team: {xg, xga, poss}, sb_opp: {xg, xga, poss} }.
    """
    try:
        from statsbombpy import sb
    except ImportError as exc:
        raise ImportError("statsbombpy no está instalado.") from exc

    events = sb.events(match_id=match_id)

    shots = events[events["type"] == "Shot"].copy()
    if "shot_statsbomb_xg" in shots.columns:
        xg_team = float(shots.loc[shots["team"] == sb_team, "shot_statsbomb_xg"].sum())
        xg_opp  = float(shots.loc[shots["team"] == sb_opp,  "shot_statsbomb_xg"].sum())
    else:
        xg_team, xg_opp = 0.0, 0.0

    passes       = events[events["type"] == "Pass"]
    total_passes = len(passes)
    if total_passes > 0:
        poss_team = round(len(passes[passes["team"] == sb_team]) / total_passes * 100, 1)
        poss_opp  = round(len(passes[passes["team"] == sb_opp])  / total_passes * 100, 1)
    else:
        poss_team = poss_opp = 50.0

    return {
        sb_team: {"xg": round(xg_team, 2), "xga": round(xg_opp,  2), "poss": poss_team},
        sb_opp:  {"xg": round(xg_opp,  2), "xga": round(xg_team, 2), "poss": poss_opp},
    }


def _build_sb_metrics_index(
    df:         pd.DataFrame,
    sb_matches: pd.DataFrame,
    name_map:   dict[str, str],
) -> dict[tuple[str, str], dict[str, Optional[float]]]:
    """
    Pre-computa en lote las métricas StatsBomb para todos los partidos únicos
    del DataFrame. 1 descarga por partido (no por fila).

    Indexa por (team_name_raw, opponent_raw) para lookup O(1) en enrich_with_statsbomb.
    Usa la columna 'team_name' del nuevo esquema.
    """
    combined_map = {**_SB_NAME_MAP, **name_map}

    # Columna de equipo en el nuevo esquema es "team_name"
    team_col = "team_name" if "team_name" in df.columns else (
        "squad" if "squad" in df.columns else "team"
    )

    unique_pairs: set[tuple[str, str]] = set()
    for _, row in df.iterrows():
        t = str(row.get(team_col, "")).strip()
        o = str(row.get("opponent", "")).strip()
        if t and o:
            unique_pairs.add(tuple(sorted([t, o])))

    log.info("[StatsBomb] Procesando %d partidos únicos en lote...", len(unique_pairs))

    metrics_index: dict[tuple[str, str], dict[str, Optional[float]]] = {}
    errors = 0

    for raw_a, raw_b in unique_pairs:
        sb_a = combined_map.get(raw_a, raw_a)
        sb_b = combined_map.get(raw_b, raw_b)

        match_id = _resolve_sb_match(sb_matches, sb_a, sb_b)
        if match_id is None:
            log.warning("[StatsBomb] Partido no encontrado: '%s' vs '%s'.", sb_a, sb_b)
            errors += 1
            continue

        try:
            result = _compute_sb_metrics_for_match(match_id, sb_a, sb_b)
            metrics_index[(raw_a, raw_b)] = result[sb_a]
            metrics_index[(raw_b, raw_a)] = result[sb_b]
        except Exception as exc:
            log.error(
                "[StatsBomb] Error en partido %d ('%s' vs '%s'): %s",
                match_id, sb_a, sb_b, exc,
            )
            errors += 1

    log.info(
        "[StatsBomb] Lote completado. %d pares procesados, %d errores.",
        len(unique_pairs) - errors, errors,
    )
    return metrics_index


def enrich_with_statsbomb(
    df_stats_wc_only: pd.DataFrame,
    name_map:         Optional[dict[str, str]] = None,
    overwrite:        bool = False,
) -> pd.DataFrame:
    """
    Enriquece df_stats_wc_only con xG, xGA y posesión desde StatsBomb.

    Trabaja con el nuevo esquema de columnas:
      · Equipo  → columna 'team_name'
      · Rival   → columna 'opponent'
      · Métricas destino: 'xg', 'xga', 'poss'  (nombres canónicos del esquema)

    Parámetros
    ----------
    df_stats_wc_only : pd.DataFrame
        Subconjunto filtrado a comp == 'WC' con el nuevo esquema de columnas.
    name_map : dict[str, str] | None
        Overrides adicionales FBref → StatsBomb. Se fusiona con _SB_NAME_MAP.
    overwrite : bool
        Si True, sobreescribe filas aunque ya tengan xg != 0.
        Si False (default), solo rellena filas donde xg es NaN o 0.

    Retorna
    -------
    pd.DataFrame con 'xg', 'xga' y 'poss' actualizadas.
    """
    if name_map is None:
        name_map = {}

    df = df_stats_wc_only.copy()

    # Columna de equipo en el nuevo esquema
    team_col = "team_name" if "team_name" in df.columns else (
        "squad" if "squad" in df.columns else "team"
    )

    # Asegurar que las columnas objetivo existen (usan nombres del nuevo esquema)
    for col in ["xg", "xga", "poss"]:
        if col not in df.columns:
            df[col] = np.nan

    if overwrite:
        candidate_mask = pd.Series([True] * len(df), index=df.index)
    else:
        candidate_mask = df["xg"].isna() | (df["xg"] == 0)

    n_candidates = candidate_mask.sum()
    if n_candidates == 0:
        log.info("[StatsBomb] Ninguna fila requiere enriquecimiento.")
        return df

    log.info(
        "[StatsBomb] %d/%d filas candidatas a enriquecimiento.",
        n_candidates, len(df),
    )

    try:
        sb_matches = _load_sb_matches()
    except (ImportError, RuntimeError) as exc:
        log.error("[StatsBomb] No se pudo inicializar: %s", exc)
        return df

    metrics_index = _build_sb_metrics_index(df[candidate_mask], sb_matches, name_map)

    if not metrics_index:
        log.warning("[StatsBomb] Índice vacío; no se enriquece ninguna fila.")
        return df

    enriched = 0
    for idx, row in df[candidate_mask].iterrows():
        team_raw = str(row.get(team_col, "")).strip()
        opp_raw  = str(row.get("opponent", "")).strip()
        metrics  = metrics_index.get((team_raw, opp_raw))
        if metrics is None:
            continue

        df.at[idx, "xg"]   = metrics["xg"]
        df.at[idx, "xga"]  = metrics["xga"]
        df.at[idx, "poss"] = metrics["poss"]
        enriched += 1

    log.info(
        "[StatsBomb] Enriquecimiento completado: %d/%d filas actualizadas.",
        enriched, n_candidates,
    )
    return df