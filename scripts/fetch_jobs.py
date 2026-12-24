#!/usr/bin/env python3
"""
DataJob Live — Collecteur backend sans CORS (100 % bibliothèque standard Python 3.11+).

Ce script :
1. Interroge en parallèle les ATS (Greenhouse US/EU, Lever US/EU, Ashby, SmartRecruiters,
   Recruitee, Workable) et les APIs Remote / Europe (Remotive, Arbeitnow, The Muse,
   Himalayas, RemoteOK, WorkingNomads, Jobicy, OpenTrain AI, We Work Remotely RSS,
   SwissDevJobs, GermanTechJobs, Hacker News « Who is hiring? »).
2. Nettoie le HTML (y compris double-encodage Greenhouse) et filtre strictement
   les offres Data Engineering / Analytics / Platform dans docs/jobs.json.
3. Mémorise l'historique des URLs vues dans docs/seen_urls.json (ordre chronologique FIFO)
   pour n'envoyer des alertes Telegram / Discord que sur les vraies nouveautés.
"""

from __future__ import annotations

import concurrent.futures
import html
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path

# =============================================================================
# 1. CONFIGURATION GÉNÉRALE & VARIABLES D'ENVIRONNEMENT
# =============================================================================
OUT_DIR = Path("docs")
JOBS_FILE = OUT_DIR / "jobs.json"
SEEN_FILE = OUT_DIR / "seen_urls.json"
MAX_SEEN_URLS = 5000


def env_int(name: str, default: int) -> int:
    """Lit un entier depuis l'environnement avec repli sûr si vide ou invalide."""
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def env_bool(name: str, default: bool) -> bool:
    """Lit un booléen depuis l'environnement avec repli sûr."""
    raw = os.getenv(name, "").strip().lower()
    if not raw:
        return default
    return raw in ("1", "true", "yes", "on")


MIN_ALERT_SCORE = env_int("MIN_ALERT_SCORE", 65)
ALERT_REQUIRE_REMOTE = env_bool("ALERT_REQUIRE_REMOTE", True)
ALERT_ALLOW_RESTRICTED = env_bool("ALERT_ALLOW_RESTRICTED", False)
MAX_ALERTS_PER_RUN = env_int("MAX_ALERTS_PER_RUN", 10)
MAX_SR_DETAILS_PER_COMPANY = 15

USER_AGENT = "DataJobRadar/1.3 (+https://github.com/datajob-radar)"
TIMEOUT = 14
MAX_WORKERS = 14

# Entreprises vérifiées et interrogées sur chaque plateforme ATS (122 boards)
SOURCES: dict[str, list[str]] = {
    "greenhouse": [
        # Data / Cloud / AI / Infra
        "databricks", "datadog", "stripe", "gitlab", "grafanalabs", "dbtlabs",
        "fivetran", "cloudflare", "elastic", "mongodb", "canonical", "contentful",
        "adyen", "airbyte", "confluent", "anthropic", "starburst", "collibra",
        "mixpanel", "intercom", "twilio", "sentry", "scaleai", "coursera", "figma",
        # France / Suisse / Belgique / Europe / Fintech
        "dataiku", "aircall", "algolia", "miraklfr", "shifttechnology", "capco",
        "artefactjobs", "artefactlinkedin", "getyourguide", "celonis", "cabify",
        "remotecom", "affirm", "addepar1", "flowtraders", "optiverus",
        "alphafmcroles", "vinteden", "monzo", "deliveroo", "nix", "opswat",
        "xebiacee",
    ],
    "lever": [
        "prima", "supercharge", "palantir", "plaid", "contentsquare", "unzer",
        "jobandtalent", "westernacher", "efficioconsulting", "xm",
    ],
    "ashby": [
        # Data / AI / DevTools
        "supabase", "posthog", "linear", "notion", "clickhouse", "redpanda-data",
        "people-data-labs", "constructor", "elevenlabs", "openai", "perplexity",
        "cohere", "baseten", "modal", "MotherDuck", "n8n", "astronomer",
        "e-source", "zetta2", "ashby",
        # France / Europe / Remote
        "doctolib", "qonto", "pennylane", "backmarket", "joko", "alan", "pigment",
        "amo", "dust", "poolside", "ramp", "kraken.com", "docplanner", "paddle",
        "masabi", "Infinite Lambda", "liqid-lig", "darkroom",
    ],
    "smartrecruiters": [
        # ESN & Data (FR / LU / CH / BE / Databricks)
        "Devoteam", "Talan", "Sia", "Scalian", "ALTEN", "EVERIENCE", "Meritis",
        "ADVENS", "PublicisGroupe",
        # Grands groupes & Tech
        "Iliad-Free", "Criteo", "Eurofins", "BoschGroup", "Ubisoft2",
        "AccorCorpo", "Visa", "NCS3",
    ],
    "recruitee": [
        "channable", "vertuoza", "qualifyzegmbh",
    ],
    "workable": [
        "huggingface", "exotec", "intetics-2", "european-dynamics",
        "and-digital", "niva-health-2",
    ],
}

# Dictionnaire de noms propres pour les slugs moins lisibles
COMPANY_NAMES: dict[str, str] = {
    "gitlab": "GitLab",
    "grafanalabs": "Grafana Labs",
    "dbtlabs": "dbt Labs",
    "mongodb": "MongoDB",
    "getyourguide": "GetYourGuide",
    "shifttechnology": "Shift Technology",
    "miraklfr": "Mirakl",
    "remotecom": "Remote.com",
    "scaleai": "Scale AI",
    "addepar1": "Addepar",
    "artefactjobs": "Artefact",
    "artefactlinkedin": "Artefact",
    "flowtraders": "Flow Traders",
    "optiverus": "Optiver",
    "alphafmcroles": "Alpha FMC",
    "vinteden": "Vinted",
    "nix": "N-iX",
    "opswat": "OPSWAT",
    "xebiacee": "Xebia CEE",
    "efficioconsulting": "Efficio",
    "xm": "XM",
    "posthog": "PostHog",
    "backmarket": "Back Market",
    "people-data-labs": "People Data Labs",
    "elevenlabs": "ElevenLabs",
    "kraken.com": "Kraken",
    "openai": "OpenAI",
    "clickhouse": "ClickHouse",
    "redpanda-data": "Redpanda",
    "MotherDuck": "MotherDuck",
    "n8n": "n8n",
    "liqid-lig": "LIQID",
    "e-source": "E Source",
    "zetta2": "ZettaSquared",
    "Sia": "Sia",
    "ALTEN": "ALTEN",
    "EVERIENCE": "Everience",
    "Iliad-Free": "Iliad / Free",
    "BoschGroup": "Bosch",
    "Ubisoft2": "Ubisoft",
    "PublicisGroupe": "Publicis Groupe",
    "AccorCorpo": "Accor",
    "NCS3": "NCS",
    "qualifyzegmbh": "Qualifyze",
    "huggingface": "Hugging Face",
    "intetics-2": "Intetics",
    "european-dynamics": "European Dynamics",
    "and-digital": "AND Digital",
    "niva-health-2": "NIVA Health",
}

KEEP_PARAMS = {"gh_jid", "id", "jobid", "job_id", "posting_id", "jid", "reqid"}
BLACKLIST_DOMAINS = ("jobleads", "jobgether", "jooble", "talent.com", "trabajo")

# =============================================================================
# 2. EXPRESSIONS RÉGULIÈRES MÉTIER (PERTINENCE, STACK, MODE, ÉLIGIBILITÉ)
# =============================================================================
STRONG_DATA_TITLE_RE = re.compile(
    r"\b(data\s+engineer(?:ing)?|analytics\s+engineer(?:ing)?|"
    r"data\s+platform(?:\s+lead|\s+engineer|\s+architect|\s+manager)?|"
    r"big\s+data(?:\s+engineer|\s+architect|\s+developer)?|"
    r"data\s+architect|architecte\s+data|"
    r"ing[eé]nieur\s+(?:big\s+)?data|ing[eé]nieur\s+(?:en\s+)?donn[eé]es|"
    r"databricks\s+(?:engineer|architect|consultant|developer|lead|specialist)|"
    r"spark\s+(?:engineer|architect|developer)|"
    r"etl\s+(?:engineer|developer|architect)|elt\s+(?:engineer|developer)|"
    r"data\s+pipeline\s+engineer|dataops|data\s+ops|"
    r"head\s+of\s+data|vp\s+(?:of\s+)?data|data\s+lead)\b",
    re.I,
)

# Exclut les rôles hors cible même si la boîte est Databricks / GitLab
EXCLUDE_TITLE_RE = re.compile(
    r"\b(support\s+engineer(?:ing)?|customer\s+support|technical\s+support|"
    r"customer\s+success|account\s+executive|account\s+manager|"
    r"sales\s+(?:engineer|rep|representative|manager|director|development|ops|operations)|"
    r"pre[- ]?sales|business\s+development|sdr|bdr|"
    r"marketing|recruiter|recruiting|talent\s+acquisition|people\s+partner|"
    r"human\s+resources|\bhr\b|legal|counsel|attorney|paralegal|"
    r"privacy|data\s+protection|data\s+entry|data\s+label(?:er|ing)|data\s+annotat\w*|"
    r"data\s+cent(?:er|re)|office\s+manager|executive\s+assistant|"
    r"finance\s+manager|accountant|accounting|payroll|procurement|fp&a|"
    r"communications|copywriter|product\s+designer|ux\s+designer|ui\s+designer|"
    r"graphic\s+designer|brand\s+manager|events?\s+manager|workplace|facilities)\b",
    re.I,
)

GENERAL_DATA_TITLE_RE = re.compile(
    r"\b(data\s+(?:analyst|scientist|science|governance|quality|model(?:er|ing|ling)|"
    r"manager|specialist|warehouse|lake|mesh)|"
    r"analytics\s+(?:lead|manager|specialist|architect|developer)|"
    r"business\s+intelligence|\bbi\s+(?:developer|engineer|analyst|lead|architect)|"
    r"ml\s+engineer|machine\s+learning\s+engineer|mlops|ai\s+engineer|"
    r"database\s+engineer|database\s+reliability)\b",
    re.I,
)

SPARK_TECH_RE = re.compile(
    r"\b(apache\s+spark|pyspark|spark\s+(?:sql|streaming|structured|core|ml|mllib|"
    r"session|dataframe|submit|jobs?|pipelines?|clusters?|workloads?|engine|"
    r"optimization|scala|python)|spark\s*/\s*(?:scala|python|sql|hadoop|kafka)|"
    r"dataproc|synapse\s+spark)\b",
    re.I,
)

# Ne compte "Databricks" comme stack technique que s'il est employé en tant qu'outil
# (évite d'importer tous les postes de la société Databricks à cause du boilerplate)
DATABRICKS_TECH_RE = re.compile(
    r"\b(?:databricks\s+(?:sql|lakehouse|workflows?|clusters?|notebooks?|platform|"
    r"certified|unity|delta|dlt|asset\s+bundles?|connect|ml|photon|runtime|"
    r"jobs?|spark|workspace|cli|api|sdk)|"
    r"(?:using|with|on|in|into|via|experience\s+with|experience\s+in|hands[- ]?on|"
    r"expertise\s+in|knowledge\s+of|proficiency\s+in|built\s+on|build\s+on|"
    r"migrat\w*\s+to)\s+databricks)\b",
    re.I,
)

# Stack Data Engineering sans faux positifs ("hiring pipeline", "sales pipeline", "CI/CD pipeline")
DATA_STACK_DESC_RE = re.compile(
    r"\b(pyspark|apache\s+spark|spark\s+(?:sql|streaming|structured|core|ml|mllib|"
    r"session|dataframe|submit|jobs?|pipelines?|clusters?|workloads?|engine|"
    r"optimization|scala|python)|delta\s+lake|delta\s+live\s+tables|unity\s+catalog|"
    r"medallion\s+architecture|data\s+lakehouse|lakehouse|data\s+warehouse|"
    r"data\s+pipelines?|etl\s+pipelines?|elt\s+pipelines?|streaming\s+pipelines?|"
    r"ingestion\s+pipelines?|analytics\s+pipelines?|batch\s+pipelines?|"
    r"airflow|dagster|prefect|dbt|fivetran|airbyte|"
    r"apache\s+kafka|apache\s+flink|debezium|apache\s+iceberg|snowflake|bigquery|redshift)\b",
    re.I,
)

FABRIC_TECH_RE = re.compile(
    r"\b(microsoft\s+fabric|ms\s+fabric|onelake|fabric\s+(?:lakehouse|warehouse|"
    r"data\s+factory|data\s+engineering|pipelines?|capacit\w*|workspace|notebooks?|"
    r"solutions?|platform|sql)|(?:into|use\s+of)\s+fabric)\b",
    re.I,
)

NON_REMOTE_RE = re.compile(
    r"\b(non[- ]?remote|not\s+(?:a\s+)?remote(?:\s+role|\s+position)?|"
    r"no\s+remote|pas\s+de\s+t[eé]l[eé]travail)\b",
    re.I,
)
HYBRID_RE = re.compile(
    r"\b(hybrid|hybride|semi[- ]?remote|partial(ly)?\s+remote|"
    r"(?:1|2|3|4|one|two|three|four)(?:\s*[-–to/]\s*(?:2|3|4|four))?\s*"
    r"(?:days?|x|jours?)\s*(?:a|per|/)?\s*(?:week|semaine)?\s*"
    r"(?:in|at|on|au|sur)\s*(?:the\s+|our\s+)?(?:office|bureau|site)|"
    r"(?:1|2|3|4)\s+jours?\s+(?:de\s+)?(?:t[eé]l[eé]travail|sur\s+site|au\s+bureau))\b",
    re.I,
)
NEGOTIABLE_RE = re.compile(
    r"\b(remote[- ]?friendly|flexible\s+working|work\s+from\s+home\s+optional|"
    r"t[eé]l[eé]travail\s+(?:possible|occasionnel|flexible|partiel)|"
    r"remote\s+possible|remote\s+negotiable|[aà]\s+n[eé]gocier)\b",
    re.I,
)
FULL_REMOTE_RE = re.compile(
    r"\b(full[- ]?remote|100\s*%\s*remote|fully\s+remote|t[eé]l[eé]travail\s+total|"
    r"remote[- ]?first|remote\s+(?:only|anywhere|worldwide|europe|eu|emea|france|"
    r"uk|germany|spain|global))\b",
    re.I,
)
US_ONLY_RE = re.compile(
    r"\b(us[\s-]*only|united\s+states\s+only|usa\s+only|san\s+francisco|new\s+york|"
    r"austin|seattle|boston|chicago|california|texas|north\s+america\s+only|"
    r"americas\s+only|canada\s+only|united\s+states)\b",
    re.I,
)
EU_OK_RE = re.compile(
    r"\b(europe|emea|france|paris(?!\s*,?\s*(?:tx|texas))|\beu\b|\buk\b|"
    r"germany|spain|switzerland|luxembourg|belgium|netherlands|worldwide|"
    r"anywhere|global)\b",
    re.I,
)
RESTRICTED_COUNTRY_RE = re.compile(
    r"\b(germany|deutschland|uk|united\s+kingdom|england|scotland|spain|poland|"
    r"cyprus|netherlands|holland|ireland|portugal|italy|austria|sweden|denmark|"
    r"norway|finland|usa|united\s+states|canada|romania|czech)\b",
    re.I,
)
RESTRICTED_CLAUSE_RE = re.compile(
    r"(?:must\s+(?:currently\s+)?(?:reside|live|be\s+based|be\s+located)\s+in|"
    r"need\s+to\s+(?:currently\s+)?(?:reside|live|be\s+based|be\s+located)\s+in|"
    r"based\s+in\s+(?:one\s+of\s+)?|remote\s+(?:only\s+)?(?:in|from)\s+)"
    r"([^.\n]{4,110})",
    re.I,
)
RESTRICTED_LOC_RE = re.compile(
    r"\bremote\s*[,–-]\s*(?:uk|united\s+kingdom|germany|deutschland|spain|poland|"
    r"usa|united\s+states|canada|netherlands|ireland|portugal|italy)\b",
    re.I,
)
LANG_DE_NL_RE = re.compile(
    r"(?:german|deutsch|allemand|dutch|nederlands|n[eé]erlandais).{0,28}"
    r"(?:required|fluent|native|strong|c1|c2|b2|proficiency|communication|courant|bilingue|exig[eé]|must)|"
    r"(?:fluent|fluency|strong|proficiency|native|business|courant|bilingue).{0,32}"
    r"(?:in\s+)?(?:english\s*(?:&|and|,)\s*)?(?:german|deutsch|allemand|dutch|nederlands|n[eé]erlandais)",
    re.I,
)


# =============================================================================
# 3. UTILITAIRES RÉSEAU, NETTOYAGE TEXTE & NORMALISATION
# =============================================================================
def http_get_text(url: str) -> str:
    """Effectue une requête GET HTTP et renvoie le corps décodé en UTF-8."""
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": USER_AGENT,
            "Accept": "application/json, application/xml, text/xml, */*",
        },
    )
    with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
        return resp.read().decode("utf-8", errors="replace")


def http_get_json(url: str):
    """Effectue une requête GET HTTP et parse la réponse JSON."""
    return json.loads(http_get_text(url))


def strip_html(raw: str) -> str:
    """
    Décode itérativement les entités HTML (corrige le double-encodage Greenhouse
    de type &lt;div&gt; et &amp;nbsp;), puis supprime proprement les balises HTML.
    """
    if not raw:
        return ""
    s = str(raw)
    # 1. Décodage des entités AVANT suppression des balises (jusqu'à stabilité)
    for _ in range(3):
        unescaped = html.unescape(s)
        if unescaped == s:
            break
        s = unescaped
    # 2. Retire commentaires et blocs script/style complets
    s = re.sub(r"<!--.*?-->", " ", s, flags=re.S)
    s = re.sub(r"<(script|style)\b[^>]*>.*?</\1>", " ", s, flags=re.I | re.S)
    # 3. Convertit la structure de bloc en retours à la ligne lisibles
    s = re.sub(r"<br\s*/?>|</(?:p|div|li|h[1-6]|tr)>", "\n", s, flags=re.I)
    s = re.sub(r"<li[^>]*>", "- ", s, flags=re.I)
    # 4. Supprime les balises HTML sans abîmer des comparaisons mathématiques ("x < 5")
    s = re.sub(r"</?[a-zA-Z!][a-zA-Z0-9:-]*(?:\s[^<>]*)?/?>", " ", s)
    # 5. Nettoie les espaces insécables et normalise la mise en forme
    s = s.replace("\xa0", " ").replace("&nbsp;", " ")
    s = re.sub(r"[ \t\r]+", " ", s)
    s = re.sub(r" *\n *", "\n", s)
    return re.sub(r"\n{3,}", "\n\n", s).strip()


def format_company(slug: str) -> str:
    """Retourne un nom d'entreprise lisible à partir de son slug ATS."""
    if slug in COMPANY_NAMES:
        return COMPANY_NAMES[slug]
    low = slug.lower()
    for key, label in COMPANY_NAMES.items():
        if key.lower() == low:
            return label
    return re.sub(r"[._-]+", " ", slug).strip().title()


def is_valid_url(url: object) -> bool:
    """Vérifie qu'une URL est bien en http(s) et non présente sur liste noire."""
    if not url or not isinstance(url, str):
        return False
    cleaned = url.strip()
    low = cleaned.lower()
    if any(bad in low for bad in BLACKLIST_DOMAINS):
        return False
    parsed = urllib.parse.urlparse(cleaned)
    return parsed.scheme in ("http", "https") and bool(parsed.netloc)


def normalize_url(url: str) -> str:
    """Normalise une URL pour la déduplication en gardant les IDs de poste (gh_jid...)."""
    try:
        p = urllib.parse.urlparse(url.strip())
        qs = urllib.parse.parse_qsl(p.query)
        kept = sorted((k.lower(), v) for k, v in qs if k.lower() in KEEP_PARAMS)
        base = f"{p.scheme}://{p.netloc}{p.path}".rstrip("/").lower()
        return f"{base}?{urllib.parse.urlencode(kept)}" if kept else base
    except Exception:
        return (url or "").strip().lower()


def parse_iso_date(val) -> str | None:
    """Convertit un timestamp (s/ms), une date ISO ou RFC 2822 en ISO-8601 UTC."""
    if val is None or val == "" or isinstance(val, bool):
        return None
    if isinstance(val, (int, float)):
        ts = val / 1000.0 if val > 10_000_000_000 else float(val)
        try:
            return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()
        except Exception:
            return None
    s = str(val).strip()
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).isoformat()
    except Exception:
        try:
            return parsedate_to_datetime(s).astimezone(timezone.utc).isoformat()
        except Exception:
            return None


def has_databricks_tech(title: str, desc: str, company: str) -> bool:
    """Détecte l'usage technique de Databricks sans être trompé par la société Databricks."""
    if re.search(r"\bdatabricks\b", title, re.I):
        return not EXCLUDE_TITLE_RE.search(title)
    if company.strip().lower() == "databricks":
        return bool(re.search(r"\bdatabricks\s+(?:sql|workflows?|clusters?|dlt|delta|unity|asset\s+bundles?|connect|photon|runtime)\b", desc, re.I))
    return bool(DATABRICKS_TECH_RE.search(desc))


def detect_work_mode(explicit: str, location: str, title: str, desc: str) -> str:
    """Classe le mode de travail : full_remote, negotiable, hybrid, onsite ou unknown."""
    exp = (explicit or "").lower().strip()
    loc_title = f"{location} {title}"
    full = f"{loc_title} {desc}"

    if NON_REMOTE_RE.search(loc_title):
        return "onsite"
    if exp == "hybrid" or HYBRID_RE.search(loc_title):
        return "hybrid"
    if exp == "remote":
        return "hybrid" if HYBRID_RE.search(desc) else "full_remote"
    if FULL_REMOTE_RE.search(full) and not NON_REMOTE_RE.search(full):
        if HYBRID_RE.search(full) and not re.search(
            r"\b(100\s*%\s*remote|full[- ]?remote|fully\s+remote|remote[- ]?first)\b",
            loc_title,
            re.I,
        ):
            return "hybrid"
        return "full_remote"
    if re.search(r"\b(remote|t[eé]l[eé]travail)\b", loc_title, re.I) and not NON_REMOTE_RE.search(loc_title):
        if HYBRID_RE.search(desc):
            return "hybrid"
        if NEGOTIABLE_RE.search(desc):
            return "negotiable"
        return "full_remote"
    if HYBRID_RE.search(desc):
        return "hybrid"
    if NEGOTIABLE_RE.search(full):
        return "negotiable"
    if exp in ("onsite", "on-site") or re.search(
        r"\b(on[- ]?site|onsite|in[- ]?office|office[- ]?based|pr[eé]sentiel|sur\s+site\s+uniquement)\b",
        full,
        re.I,
    ) or NON_REMOTE_RE.search(full):
        return "onsite"
    return "unknown"


def quick_score(job: dict) -> tuple[int, bool, bool]:
    """
    Calcule un score rapide (0-99) pour filtrer les alertes Telegram / Discord.
    Retourne : (score, is_remote_eu, is_restricted).
    """
    title = job.get("title", "")
    desc = job.get("description", "")
    company = job.get("company", "")
    location = job.get("location", "")
    full = f"{title} {desc}"
    loc_title = f"{location} {title}"

    # 1. Stack cœur (max 55 pts)
    core = 0
    if has_databricks_tech(title, desc, company):
        core += 22
    if re.search(r"\bpyspark\b", full, re.I):
        core += 18
    if SPARK_TECH_RE.search(full):
        core += 14
    if re.search(r"\bpython\b", full, re.I):
        core += 12
    score = min(55, core)

    # 2. Écosystème complémentaire (max 15 pts)
    eco = 0
    for pattern, weight in (
        (r"\bdelta\s*lake\b", 5),
        (r"\bunity\s*catalog\b", 5),
        (r"\bazure\b", 4),
        (r"\bairflow\b", 4),
        (r"\bdbt\b", 4),
        (r"\bkafka\b", 4),
        (r"\bsql\b", 3),
        (r"\bterraform\b", 3),
        (r"\bci/cd\b", 3),
        (r"\baws\b", 3),
        (r"\bgcp\b", 3),
    ):
        if re.search(pattern, full, re.I):
            eco += weight
    if FABRIC_TECH_RE.search(full):
        eco += 3
    score += min(15, eco)

    # 3. Poste et séniorité (max 18 pts)
    if STRONG_DATA_TITLE_RE.search(title):
        score += 15
    elif GENERAL_DATA_TITLE_RE.search(title):
        score += 8
    is_junior = bool(re.search(r"\b(junior|intern|internship|stage|stagiaire|alternant|apprentice)\b", title, re.I))
    if is_junior:
        score = max(0, score - 12)
    elif re.search(r"\b(senior|sr\.?|lead|staff|principal|architect|architecte)\b", title, re.I):
        score += 3

    # 4. Mode de travail (max 12 pts)
    wm = detect_work_mode(job.get("explicitWorkMode", ""), location, title, desc)
    score += {"full_remote": 12, "negotiable": 8, "hybrid": 4, "unknown": 3, "onsite": 0}.get(wm, 3)

    # 5. Détection des blocages (résidence hors FR, allemand/néerlandais requis, junior)
    is_restricted = is_junior
    clause_match = RESTRICTED_CLAUSE_RE.search(full)
    if clause_match:
        clause = clause_match.group(1)
        if RESTRICTED_COUNTRY_RE.search(clause) and not re.search(r"\b(france|worldwide|anywhere|europe|eu|emea)\b", clause, re.I):
            is_restricted = True
    if RESTRICTED_LOC_RE.search(location) and not re.search(r"\b(france|fr|europe|emea|eu|worldwide|anywhere)\b", location, re.I):
        is_restricted = True
    if LANG_DE_NL_RE.search(full):
        is_restricted = True

    is_us_only = bool(US_ONLY_RE.search(loc_title) and not EU_OK_RE.search(loc_title))
    is_remote_eu = (wm == "full_remote") and not is_us_only

    return min(99, score), is_remote_eu, is_restricted


def make_job(
    source_label: str,
    title: object,
    company: object,
    url: object,
    location: object = "",
    date=None,
    updated_at=None,
    description: object = "",
    salary: object = "",
    explicit_wm: str = "",
) -> dict | None:
    """Filtre la pertinence Data Engineering et construit l'objet JSON lu par dataradar.html v9."""
    if not is_valid_url(url):
        return None
    clean_title = str(title or "").strip()
    if not clean_title:
        return None
    clean_company = str(company or "Entreprise").strip()
    clean_desc = strip_html(str(description or ""))

    # 1. Match fort sur l'intitulé (hors Data Protection / Data Center / Data Entry)
    is_strong_title = bool(STRONG_DATA_TITLE_RE.search(clean_title))
    if not is_strong_title:
        # 2. Rejette les titres clairement hors cible (Support, Sales, RH, Legal, Privacy...)
        if EXCLUDE_TITLE_RE.search(clean_title):
            return None

        # 3. Match sur un intitulé Data / BI / ML général OU une vraie stack Data en description
        is_general_title = bool(GENERAL_DATA_TITLE_RE.search(clean_title))
        has_real_stack = bool(DATA_STACK_DESC_RE.search(clean_desc)) or has_databricks_tech(
            clean_title, clean_desc, clean_company
        )
        if not (is_general_title or has_real_stack):
            return None

    return {
        "sourceLabel": source_label,
        "title": clean_title,
        "company": clean_company,
        "url": str(url).strip(),
        "location": str(location or "Remote").strip(),
        "date": parse_iso_date(date),
        "updatedAt": parse_iso_date(updated_at),
        "description": clean_desc[:6500],
        "salary": str(salary or "").strip(),
        "explicitWorkMode": explicit_wm or "",
    }


# =============================================================================
# 4. CONNECTEURS ATS & APIS PUBLIQUES (SANS BLOCAGE CORS)
# =============================================================================
def fetch_greenhouse(slug: str) -> tuple[str, list[dict]]:
    label = f"greenhouse:{slug}"
    for host in ("boards-api.greenhouse.io", "boards-api.eu.greenhouse.io"):
        try:
            data = http_get_json(f"https://{host}/v1/boards/{urllib.parse.quote(slug)}/jobs?content=true")
            jobs = [
                j for j in (
                    make_job(
                        "Greenhouse",
                        r.get("title"),
                        format_company(slug),
                        r.get("absolute_url"),
                        location=(r.get("location") or {}).get("name", ""),
                        date=r.get("first_published") or r.get("updated_at"),
                        updated_at=r.get("updated_at"),
                        description=r.get("content", ""),
                    )
                    for r in data.get("jobs", [])
                ) if j
            ]
            return label, jobs
        except urllib.error.HTTPError as e:
            if e.code != 404:
                print(f"[WARN] {label} HTTP {e.code}")
                break
        except Exception as e:
            print(f"[WARN] {label}: {e}")
            break
    return label, []


def fetch_lever(slug: str) -> tuple[str, list[dict]]:
    label = f"lever:{slug}"
    for host in ("api.lever.co", "api.eu.lever.co"):
        try:
            data = http_get_json(f"https://{host}/v0/postings/{urllib.parse.quote(slug)}?mode=json")
            if not isinstance(data, list):
                return label, []
            jobs = [
                j for j in (
                    make_job(
                        "Lever",
                        r.get("text"),
                        format_company(slug),
                        r.get("hostedUrl"),
                        location=(r.get("categories") or {}).get("location") or r.get("workplaceType", ""),
                        date=r.get("createdAt"),
                        description=f"{r.get('descriptionPlain', '')} {r.get('additionalPlain', '')}",
                        explicit_wm=r.get("workplaceType", ""),
                    )
                    for r in data
                ) if j
            ]
            return label, jobs
        except urllib.error.HTTPError as e:
            if e.code != 404:
                print(f"[WARN] {label} HTTP {e.code}")
                break
        except Exception as e:
            print(f"[WARN] {label}: {e}")
            break
    return label, []


def fetch_ashby(slug: str) -> tuple[str, list[dict]]:
    label = f"ashby:{slug}"
    try:
        data = http_get_json(f"https://api.ashbyhq.com/posting-api/job-board/{urllib.parse.quote(slug)}")
        jobs = [
            j for j in (
                make_job(
                    "Ashby",
                    r.get("title"),
                    format_company(slug),
                    r.get("jobUrl"),
                    location=r.get("location") or ("Remote" if r.get("isRemote") else ""),
                    date=r.get("publishedAt"),
                    description=r.get("descriptionPlain") or r.get("descriptionHtml") or "",
                    salary=(r.get("compensation") or {}).get("compensationTierSummary", ""),
                    explicit_wm=r.get("workplaceType") or ("remote" if r.get("isRemote") else ""),
                )
                for r in data.get("jobs", [])
            ) if j
        ]
        return label, jobs
    except Exception as e:
        print(f"[WARN] {label}: {e}")
        return label, []


def fetch_smartrecruiters(slug: str) -> tuple[str, list[dict]]:
    label = f"smartrecruiters:{slug}"
    out: list[dict] = []
    details_fetched = 0
    seen_ids: set[str] = set()
    raw_postings: list[dict] = []

    # Combine les requêtes "data" et "databricks" pour éviter de manquer des postes ESN
    for query, limit in (("data", 100), ("databricks", 50)):
        try:
            data = http_get_json(
                f"https://api.smartrecruiters.com/v1/companies/{urllib.parse.quote(slug)}"
                f"/postings?q={query}&limit={limit}"
            )
            for item in data.get("content", []):
                pid = str(item.get("id") or "")
                if pid and pid not in seen_ids:
                    seen_ids.add(pid)
                    raw_postings.append(item)
        except Exception as e:
            if query == "data":
                print(f"[WARN] {label}: {e}")
                return label, out

    for r in raw_postings:
        loc_obj = r.get("location") or {}
        loc = ", ".join(x for x in (loc_obj.get("city"), loc_obj.get("country")) if x)
        is_remote = bool(loc_obj.get("remote"))
        is_hybrid = bool(loc_obj.get("hybrid"))
        title = str(r.get("name") or "")
        desc = f"{title} {(r.get('department') or {}).get('label', '')} {(r.get('function') or {}).get('label', '')} {loc}"
        salary = ""

        # Charge le texte complet sur les postes Data Engineer (plafonné par entreprise)
        if STRONG_DATA_TITLE_RE.search(title) and details_fetched < MAX_SR_DETAILS_PER_COMPANY:
            details_fetched += 1
            try:
                det = http_get_json(
                    f"https://api.smartrecruiters.com/v1/companies/{urllib.parse.quote(slug)}/postings/{r.get('id')}"
                )
                sec = (det.get("jobAd") or {}).get("sections") or {}
                full_txt = "\n\n".join(
                    (sec.get(k) or {}).get("text", "")
                    for k in ("companyDescription", "jobDescription", "qualifications", "additionalInformation")
                )
                if full_txt.strip():
                    desc = full_txt
                comp = det.get("compensation") or {}
                if comp.get("min") or comp.get("max"):
                    salary = f"{comp.get('min', '')}-{comp.get('max', '')} {comp.get('currency', 'EUR')}".strip()
            except Exception:
                pass

        job = make_job(
            "SmartRecruiters",
            title,
            (r.get("company") or {}).get("name") or format_company(slug),
            f"https://jobs.smartrecruiters.com/{urllib.parse.quote(slug)}/{r.get('id')}",
            location=f"Remote ({loc or 'Europe'})" if is_remote else loc,
            date=r.get("releasedDate"),
            description=desc,
            salary=salary,
            explicit_wm="remote" if is_remote else ("hybrid" if is_hybrid else ""),
        )
        if job:
            out.append(job)

    return label, out


def fetch_recruitee(slug: str) -> tuple[str, list[dict]]:
    label = f"recruitee:{slug}"
    try:
        data = http_get_json(f"https://{urllib.parse.quote(slug)}.recruitee.com/api/offers/")
        jobs = []
        for r in data.get("offers", []):
            explicit_wm = "remote" if r.get("remote") else ("hybrid" if r.get("hybrid") else ("onsite" if r.get("on_site") else ""))
            sal = ""
            if r.get("min_salary") or r.get("max_salary"):
                sal = f"{r.get('min_salary', '')}-{r.get('max_salary', '')} {r.get('salary_currency', 'EUR')}".strip()
            job = make_job(
                "Recruitee",
                r.get("title"),
                r.get("company_name") or format_company(slug),
                r.get("careers_url"),
                location=r.get("location") or ("Remote" if r.get("remote") else ""),
                date=r.get("published_at") or r.get("created_at"),
                description=f"{r.get('description', '')}\n{r.get('requirements', '')}",
                salary=sal,
                explicit_wm=explicit_wm,
            )
            if job:
                jobs.append(job)
        return label, jobs
    except Exception as e:
        print(f"[WARN] {label}: {e}")
        return label, []


def fetch_workable(slug: str) -> tuple[str, list[dict]]:
    label = f"workable:{slug}"
    try:
        data = http_get_json(f"https://apply.workable.com/api/v1/widget/accounts/{urllib.parse.quote(slug)}")
        company = data.get("name") or format_company(slug)
        jobs = []
        for r in data.get("jobs", []):
            loc = ", ".join(x for x in (r.get("city"), r.get("country")) if x)
            if r.get("telecommuting"):
                loc = f"Remote ({loc})" if loc else "Remote"
            job = make_job(
                "Workable",
                r.get("title"),
                company,
                r.get("url") or r.get("application_url"),
                location=loc,
                date=r.get("published_on"),
                description=f"{r.get('title', '')} {r.get('department', '')} {r.get('employment_type', '')}",
                explicit_wm="remote" if r.get("telecommuting") else "",
            )
            if job:
                jobs.append(job)
        return label, jobs
    except Exception as e:
        print(f"[WARN] {label}: {e}")
        return label, []


def fetch_remotive() -> tuple[str, list[dict]]:
    """Récupère les offres Data en full remote depuis l'API publique Remotive."""
    label = "api:remotive"
    try:
        data = http_get_json("https://remotive.com/api/remote-jobs?category=data")
        raw_jobs = data.get("jobs", []) if isinstance(data, dict) else []
        jobs = [
            j for j in (
                make_job(
                    "Remotive",
                    r.get("title"),
                    r.get("company_name"),
                    r.get("url"),
                    location=r.get("candidate_required_location") or "Remote",
                    date=r.get("publication_date"),
                    description=r.get("description", ""),
                    salary=r.get("salary", ""),
                    explicit_wm="remote",
                )
                for r in raw_jobs if isinstance(r, dict)
            ) if j
        ]
        return label, jobs
    except Exception as e:
        print(f"[WARN] {label}: {e}")
        return label, []


def fetch_arbeitnow() -> tuple[str, list[dict]]:
    label = "api:arbeitnow"
    out: list[dict] = []
    for page in (1, 2, 3, 4, 5):
        try:
            data = http_get_json(f"https://www.arbeitnow.com/api/job-board-api?page={page}")
            items = data.get("data", [])
            if not items:
                break
            for r in items:
                job = make_job(
                    "Arbeitnow",
                    r.get("title"),
                    r.get("company_name"),
                    r.get("url"),
                    location=r.get("location") or ("Remote Europe" if r.get("remote") else "Europe"),
                    date=r.get("created_at"),
                    description=f"{r.get('description', '')} {' '.join(str(t) for t in (r.get('tags') or []))}",
                    explicit_wm="remote" if r.get("remote") else "",
                )
                if job:
                    out.append(job)
        except Exception as e:
            print(f"[WARN] {label} page {page}: {e}")
            break
    return label, out


def fetch_themuse() -> tuple[str, list[dict]]:
    label = "api:themuse"
    locations = (
        "Flexible%20%2F%20Remote",
        "Paris%2C%20France",
        "Zurich%2C%20Switzerland",
        "Luxembourg",
        "Brussels%2C%20Belgium",
        "Amsterdam%2C%20Netherlands",
        "Berlin%2C%20Germany",
        "London%2C%20United%20Kingdom",
    )
    categories = ("Data%20Science", "Data%20and%20Analytics")
    out: list[dict] = []
    for cat in categories:
        for loc_q in locations:
            url = f"https://www.themuse.com/api/public/jobs?category={cat}&location={loc_q}&page=1"
            try:
                data = http_get_json(url)
                for r in data.get("results", []):
                    loc = ", ".join(str(l.get("name", "")) for l in (r.get("locations") or []) if isinstance(l, dict))
                    job = make_job(
                        "The Muse",
                        r.get("name"),
                        (r.get("company") or {}).get("name") or "Entreprise",
                        (r.get("refs") or {}).get("landing_page"),
                        location=loc or "Remote",
                        date=r.get("publication_date"),
                        description=r.get("contents", ""),
                        explicit_wm="remote" if re.search(r"remote|flexible", loc, re.I) else "",
                    )
                    if job:
                        out.append(job)
                time.sleep(0.15)
            except Exception as e:
                print(f"[WARN] {label} ({cat}/{loc_q}): {e}")
    return label, out


def fetch_himalayas() -> tuple[str, list[dict]]:
    label = "api:himalayas"
    out: list[dict] = []
    queries = (
        "data%20engineer",
        "databricks",
        "pyspark",
        "analytics%20engineer",
        "data%20platform",
    )
    for query in queries:
        try:
            data = http_get_json(f"https://himalayas.app/jobs/api/search?q={query}&sort=recent")
            for r in data.get("jobs", []):
                sal = (
                    f"{r.get('minSalary', '')}-{r.get('maxSalary', '')} {r.get('currency', '')}".strip()
                    if (r.get("minSalary") or r.get("maxSalary"))
                    else ""
                )
                locs = [str(x) for x in (r.get("locationRestrictions") or []) if x]
                cats = [str(x) for x in (r.get("categories") or []) if x]
                job = make_job(
                    "Himalayas",
                    r.get("title"),
                    r.get("companyName"),
                    r.get("applicationLink") or r.get("guid"),
                    location=f"Remote ({', '.join(locs)})" if locs else "Remote Worldwide",
                    date=r.get("pubDate"),
                    description=f"{r.get('excerpt', '')} {r.get('description', '')} {' '.join(cats)}",
                    salary=sal,
                    explicit_wm="remote",
                )
                if job:
                    out.append(job)
            time.sleep(0.2)
        except Exception as e:
            print(f"[WARN] {label} ({query}): {e}")
    return label, out


def fetch_remoteok() -> tuple[str, list[dict]]:
    label = "api:remoteok"
    out: list[dict] = []
    try:
        data = http_get_json("https://remoteok.com/api")
        items = data[1:250] if isinstance(data, list) else []
        for r in items:
            if not isinstance(r, dict):
                continue
            raw_url = str(r.get("url") or r.get("apply_url") or "").strip()
            if raw_url.startswith("/"):
                raw_url = f"https://remoteok.com{raw_url}"
            sal = (
                f"${r.get('salary_min', '')}-{r.get('salary_max', '')}"
                if (r.get("salary_min") or r.get("salary_max"))
                else ""
            )
            tags = [str(t) for t in (r.get("tags") or []) if t]
            job = make_job(
                "RemoteOK",
                r.get("position"),
                r.get("company"),
                raw_url,
                location=r.get("location") or "Remote Worldwide",
                date=r.get("date"),
                description=f"{r.get('description', '')} {' '.join(tags)}",
                salary=sal,
                explicit_wm="remote",
            )
            if job:
                out.append(job)
    except Exception as e:
        print(f"[WARN] {label}: {e}")
    return label, out


def fetch_workingnomads() -> tuple[str, list[dict]]:
    label = "api:workingnomads"
    try:
        data = http_get_json("https://www.workingnomads.com/api/exposed_jobs/")
        items = data[:250] if isinstance(data, list) else []
        jobs = [
            j for j in (
                make_job(
                    "WorkingNomads",
                    r.get("title"),
                    r.get("company_name"),
                    r.get("url"),
                    location=r.get("location") or "Remote",
                    date=r.get("pub_date"),
                    description=f"{r.get('description', '')} {r.get('tags', '')}",
                    explicit_wm="remote",
                )
                for r in items if isinstance(r, dict)
            ) if j
        ]
        return label, jobs
    except Exception as e:
        print(f"[WARN] {label}: {e}")
        return label, []


def fetch_techjobs_light(api_url: str, base_url: str, source_label: str, country: str, cur: str) -> tuple[str, list[dict]]:
    label = f"api:{source_label.lower().split()[0]}"
    out: list[dict] = []
    wm_map = {"remote": "remote", "hybrid": "hybrid", "office": "onsite"}
    try:
        data = http_get_json(api_url)
        for r in (data if isinstance(data, list) else []):
            if not isinstance(r, dict):
                continue
            sal = (
                f"{cur} {r.get('annualSalaryFrom', '')}-{r.get('annualSalaryTo', '')}".strip()
                if (r.get("annualSalaryFrom") or r.get("annualSalaryTo"))
                else ""
            )
            techs = [str(t) for t in (r.get("technologies") or []) if t]
            job = make_job(
                source_label,
                r.get("name"),
                r.get("company"),
                f"{base_url}/jobs/{r.get('jobUrl', '')}",
                location=f"{r.get('city') or country}, {country}",
                date=r.get("activeFrom"),
                description=f"{r.get('name', '')} {' '.join(techs)}",
                salary=sal,
                explicit_wm=wm_map.get(str(r.get("workplace") or "").lower(), ""),
            )
            if job:
                out.append(job)
    except Exception as e:
        print(f"[WARN] {label}: {e}")
    return label, out


def fetch_wwr_rss() -> tuple[str, list[dict]]:
    label = "api:weworkremotely"
    out: list[dict] = []
    for rss_url in (
        "https://weworkremotely.com/categories/remote-back-end-programming-jobs.rss",
        "https://weworkremotely.com/categories/remote-full-stack-programming-jobs.rss",
        "https://weworkremotely.com/categories/remote-devops-sysadmin-jobs.rss",
    ):
        try:
            xml_txt = http_get_text(rss_url)
            root = ET.fromstring(xml_txt)
            for item in root.findall("./channel/item")[:75]:
                full_title = (item.findtext("title") or "").strip()
                parts = full_title.split(":", 1)
                company = parts[0].strip() if len(parts) > 1 else "Remote Company"
                title = parts[1].strip() if len(parts) > 1 else full_title
                job = make_job(
                    "We Work Remotely",
                    title,
                    company,
                    item.findtext("link") or "",
                    location="Remote",
                    date=item.findtext("pubDate"),
                    description=item.findtext("description") or "",
                    explicit_wm="remote",
                )
                if job:
                    out.append(job)
        except Exception as e:
            print(f"[WARN] {label} ({rss_url}): {e}")
    return label, out


def fetch_jobicy() -> tuple[str, list[dict]]:
    label = "api:jobicy"
    urls = (
        "https://jobicy.com/api/v2/remote-jobs?count=50&tag=data",
        "https://jobicy.com/api/v2/remote-jobs?count=50&tag=python",
        "https://jobicy.com/api/v2/remote-jobs?count=50&geo=europe&tag=data",
        "https://jobicy.com/api/v2/remote-jobs?count=50&geo=france",
        "https://jobicy.com/api/v2/remote-jobs?count=50&geo=switzerland",
    )
    out: list[dict] = []
    for url in urls:
        try:
            data = http_get_json(url)
            for r in data.get("jobs", []):
                job = make_job(
                    "Jobicy",
                    r.get("jobTitle"),
                    r.get("companyName"),
                    r.get("url"),
                    location=r.get("jobGeo") or "Remote",
                    date=r.get("pubDate"),
                    description=r.get("jobExcerpt", ""),
                    salary=(
                        f"{r.get('annualSalaryMin', '')}-{r.get('annualSalaryMax', '')} {r.get('salaryCurrency', '')}".strip()
                        if (r.get("annualSalaryMin") or r.get("annualSalaryMax"))
                        else ""
                    ),
                    explicit_wm="remote",
                )
                if job:
                    out.append(job)
            time.sleep(0.3)
        except urllib.error.HTTPError as e:
            print(f"[WARN] {label} HTTP {e.code} ({url})")
            if e.code == 429:
                break
        except Exception as e:
            print(f"[WARN] {label}: {e}")
    return label, out


def fetch_opentrain() -> tuple[str, list[dict]]:
    label = "api:opentrain"
    out: list[dict] = []
    try:
        data = http_get_json("https://www.opentrain.ai/app/api/public/v1/jobs?limit=100&order=newest")
        raw_jobs = data.get("jobs") or data.get("data") or (data if isinstance(data, list) else [])
        for r in raw_jobs:
            if not isinstance(r, dict):
                continue
            countries = [str(c) for c in (r.get("countries") or []) if c]
            loc = f"Remote ({', '.join(countries)})" if countries else "Remote Worldwide"
            sal = r.get("paySummary") or (
                f"{r.get('payMin', '')}-{r.get('payMax', '')} {r.get('payCurrency', 'USD')}".strip()
                if (r.get("payMin") or r.get("payMax"))
                else ""
            )
            skills = [str(s) for s in (r.get("skills") or []) if s]
            job = make_job(
                "OpenTrain AI",
                r.get("title"),
                r.get("companyName") or "OpenTrain AI",
                r.get("applyUrl") or r.get("url"),
                location=loc,
                date=r.get("datePosted") or r.get("updatedAt"),
                description=f"{r.get('summary', '')} {r.get('descriptionText', '')} {' '.join(skills)}",
                salary=sal,
                explicit_wm="remote",
            )
            if job:
                out.append(job)
    except Exception as e:
        print(f"[WARN] {label}: {e}")
    return label, out


def fetch_hackernews_hiring() -> tuple[str, list[dict]]:
    """Parse le dernier thread mensuel 'Ask HN: Who is hiring?' via l'API publique Algolia."""
    label = "api:hackernews"
    out: list[dict] = []
    try:
        search = http_get_json(
            "https://hn.algolia.com/api/v1/search_by_date?tags=story&query=Ask%20HN%20Who%20is%20hiring"
        )
        story = next(
            (h for h in search.get("hits", []) if "who is hiring" in str(h.get("title", "")).lower()),
            None,
        )
        if not story or not story.get("objectID"):
            return label, out

        item = http_get_json(f"https://hn.algolia.com/api/v1/items/{story['objectID']}")
        for child in (item.get("children") or []):
            raw_html = child.get("text") or ""
            if not raw_html:
                continue
            plain = strip_html(raw_html)
            first_line = plain.splitlines()[0].strip() if plain else ""
            if not first_line:
                continue

            parts = [p.strip() for p in first_line.split("|")]
            company = parts[0][:80] if parts else "Startup HN"
            role = parts[1][:120] if len(parts) > 1 else first_line[:120]
            location = parts[2][:100] if len(parts) > 2 else ""

            # Ne garde que les annonces contenant un vrai signal Data Engineering / Stack
            if not (
                STRONG_DATA_TITLE_RE.search(first_line)
                or (GENERAL_DATA_TITLE_RE.search(first_line) and DATA_STACK_DESC_RE.search(plain))
            ):
                continue

            url_match = re.search(r"https?://[^\s<>)\"']+", raw_html)
            job_url = url_match.group(0).rstrip(".,;:") if url_match else f"https://news.ycombinator.com/item?id={child.get('id')}"
            job = make_job(
                "HN Who is Hiring",
                role,
                company,
                job_url,
                location=location or ("Remote" if re.search(r"\bremote\b", first_line, re.I) else ""),
                date=child.get("created_at"),
                description=plain,
                explicit_wm="remote" if re.search(r"\bremote\b", first_line, re.I) else "",
            )
            if job:
                out.append(job)
    except Exception as e:
        print(f"[WARN] {label}: {e}")
    return label, out


# =============================================================================
# 5. MÉMOIRE DES OFFRES VUES (FIFO) & ALERTES TELEGRAM / DISCORD
# =============================================================================
def load_seen_urls() -> tuple[list[str], bool]:
    """Charge la liste ordonnée des URLs déjà vues (et indique si c'est le 1er run)."""
    if not SEEN_FILE.exists():
        return [], True
    try:
        raw = json.loads(SEEN_FILE.read_text(encoding="utf-8"))
        if isinstance(raw, list):
            return [str(u) for u in raw if isinstance(u, str)], False
    except Exception as e:
        print(f"[WARN] Impossible de lire {SEEN_FILE}, réinitialisation : {e}")
    return [], True


def build_alert_message(candidates: list[tuple[int, dict]], max_chars: int) -> str:
    """Assemble le message d'alerte sans jamais couper une URL en plein milieu."""
    header = f"DataJob Live — {len(candidates)} nouvelle(s) offre(s) cible(s) :"
    lines = [header]
    total_len = len(header)

    for score, j in candidates[:MAX_ALERTS_PER_RUN]:
        sal = f" | {j['salary']}" if j.get("salary") else ""
        block = (
            f"\n\n• [{score}%] {j['title']} — {j['company']}"
            f"\n  {j['location']}{sal} ({j['sourceLabel']})"
            f"\n  {j['url']}"
        )
        if total_len + len(block) > max_chars:
            break
        lines.append(block)
        total_len += len(block)

    return "".join(lines)


def send_telegram(token: str, chat_id: str, text: str) -> None:
    payload = urllib.parse.urlencode(
        {"chat_id": chat_id, "text": text, "disable_web_page_preview": "true"}
    ).encode("utf-8")
    req = urllib.request.Request(f"https://api.telegram.org/bot{token}/sendMessage", data=payload)
    with urllib.request.urlopen(req, timeout=10):
        pass


def send_discord(webhook_url: str, text: str) -> None:
    data = json.dumps({"content": text}).encode("utf-8")
    req = urllib.request.Request(
        webhook_url,
        data=data,
        headers={"Content-Type": "application/json", "User-Agent": USER_AGENT},
    )
    with urllib.request.urlopen(req, timeout=10):
        pass


def notify_new_matches(jobs: list[dict], prev_seen_list: list[str], first_run: bool) -> list[str]:
    """Identifie les nouvelles offres, envoie les alertes et conserve l'ordre FIFO."""
    seen_set = set(prev_seen_list)
    updated_list = list(prev_seen_list)
    candidates: list[tuple[int, dict]] = []

    for j in jobs:
        nu = normalize_url(j["url"])
        if nu in seen_set:
            continue
        seen_set.add(nu)
        updated_list.append(nu)

        if first_run:
            continue
        score, is_remote_eu, is_restricted = quick_score(j)
        if score < MIN_ALERT_SCORE:
            continue
        if ALERT_REQUIRE_REMOTE and not is_remote_eu:
            continue
        if not ALERT_ALLOW_RESTRICTED and is_restricted:
            continue
        candidates.append((score, j))

    if candidates:
        candidates.sort(key=lambda x: x[0], reverse=True)
        tg_token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
        tg_chat = os.getenv("TELEGRAM_CHAT_ID", "").strip()
        discord_url = os.getenv("DISCORD_WEBHOOK_URL", "").strip()

        if tg_token and tg_chat:
            try:
                send_telegram(tg_token, tg_chat, build_alert_message(candidates, 3950))
                print(f"[INFO] Alerte Telegram envoyée ({len(candidates)} offre(s)).")
            except Exception as e:
                print(f"[WARN] Échec envoi Telegram : {e}")

        if discord_url:
            try:
                send_discord(discord_url, build_alert_message(candidates, 1950))
                print(f"[INFO] Alerte Discord envoyée ({len(candidates)} offre(s)).")
            except Exception as e:
                print(f"[WARN] Échec envoi Discord : {e}")
    else:
        print(f"[INFO] Aucune nouvelle alerte envoyée (first_run={first_run}).")

    # Conserve uniquement les MAX_SEEN_URLS plus récentes (FIFO)
    return updated_list[-MAX_SEEN_URLS:]


# =============================================================================
# 6. EXÉCUTION PRINCIPALE
# =============================================================================
def main() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)

    tasks = []
    for slug in SOURCES["greenhouse"]:
        tasks.append(lambda s=slug: fetch_greenhouse(s))
    for slug in SOURCES["lever"]:
        tasks.append(lambda s=slug: fetch_lever(s))
    for slug in SOURCES["ashby"]:
        tasks.append(lambda s=slug: fetch_ashby(s))
    for slug in SOURCES["smartrecruiters"]:
        tasks.append(lambda s=slug: fetch_smartrecruiters(s))
    for slug in SOURCES["recruitee"]:
        tasks.append(lambda s=slug: fetch_recruitee(s))
    for slug in SOURCES["workable"]:
        tasks.append(lambda s=slug: fetch_workable(s))

    tasks.extend([
        fetch_remotive,
        fetch_arbeitnow,
        fetch_themuse,
        fetch_himalayas,
        fetch_remoteok,
        fetch_workingnomads,
        fetch_jobicy,
        fetch_opentrain,
        fetch_wwr_rss,
        fetch_hackernews_hiring,
        lambda: fetch_techjobs_light(
            "https://swissdevjobs.ch/api/jobsLight",
            "https://swissdevjobs.ch",
            "SwissDevJobs (CH)",
            "Switzerland",
            "CHF",
        ),
        lambda: fetch_techjobs_light(
            "https://germantechjobs.de/api/jobsLight",
            "https://germantechjobs.de",
            "GermanTechJobs (DE)",
            "Germany",
            "€",
        ),
    ])

    raw_jobs: list[dict] = []
    active_sources = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        for label, res in pool.map(lambda fn: fn(), tasks):
            if res:
                active_sources += 1
                raw_jobs.extend(res)
                print(f"[SRC] {label}: {len(res)} offre(s)")

    # Déduplication par URL normalisée et par (entreprise, titre, localisation)
    seen_urls: set[str] = set()
    seen_pairs: set[str] = set()
    deduped: list[dict] = []
    for j in raw_jobs:
        nu = normalize_url(j["url"])
        loc_key = re.sub(r"[^a-z0-9]+", " ", j.get("location", "").lower()).strip()[:40]
        pk = f"{j['company'].lower()}::{j['title'].lower()}::{loc_key}"
        if nu in seen_urls or pk in seen_pairs:
            continue
        seen_urls.add(nu)
        seen_pairs.add(pk)
        deduped.append(j)

    # Tri des plus récentes aux plus anciennes (dates absentes en fin de liste)
    deduped.sort(key=lambda x: x.get("date") or "", reverse=True)

    payload = {
        "generatedAt": datetime.now(timezone.utc).isoformat(),
        "count": len(deduped),
        "jobs": deduped,
    }
    JOBS_FILE.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")

    # Alertes et sauvegarde FIFO des URLs vues
    prev_seen_list, first_run = load_seen_urls()
    updated_seen_list = notify_new_matches(deduped, prev_seen_list, first_run)
    SEEN_FILE.write_text(json.dumps(updated_seen_list), encoding="utf-8")

    print(
        f"OK — {len(deduped)} offres propres écrites dans {JOBS_FILE} "
        f"({active_sources}/{len(tasks)} sources actives, {len(raw_jobs)} avant dédup, first_run={first_run})"
    )


if __name__ == "__main__":
    main()
