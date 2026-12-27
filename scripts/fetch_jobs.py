#!/usr/bin/env python3
"""
DataJob Live — Collecteur backend sans CORS (100 % bibliothèque standard Python 3.11+).

Ce script :
1. Interroge en parallèle les ATS (Greenhouse US/EU, Lever US/EU, Ashby, SmartRecruiters,
   Recruitee, Workable) et les APIs Remote / Europe (Remotive, Arbeitnow, Himalayas,
   RemoteOK, WorkingNomads, Jobicy, OpenTrain AI, 4dayweek.io, RemoteJobs.org,
   NoFluffJobs EU, JustJoin.it candidate-api, We Work Remotely RSS, BerlinStartupJobs RSS,
   SwissDevJobs, GermanTechJobs, DevITjobs FR/NL/UK, Hacker News « Who is hiring? »,
   + connecteurs optionnels Adzuna Europe, France Travail v2 et JSearch / RapidAPI).
2. Nettoie le HTML (y compris double-encodage Greenhouse) et filtre strictement
   les offres Data Engineering / Analytics / Platform dans docs/jobs.json.
3. Conserve la fiche la plus riche lors de la déduplication, protège docs/jobs.json
   contre un run vide, mémorise l'historique FIFO dans docs/seen_urls.json et alerte
   sur Telegram / Discord pour les opportunités Full Remote ou Hybrides Europe.
"""

from __future__ import annotations

import concurrent.futures
import gzip
import html
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path

# =============================================================================
# 1. CONFIGURATION GÉNÉRALE & VARIABLES D'ENVIRONNEMENT
# =============================================================================
OUT_DIR = Path("docs")
JOBS_FILE = OUT_DIR / "jobs.json"
SEEN_FILE = OUT_DIR / "seen_urls.json"
JSEARCH_STATE_FILE = OUT_DIR / "jsearch_state.json"
JSEARCH_CACHE_DAYS = 14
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
ALERT_REQUIRE_REMOTE = env_bool("ALERT_REQUIRE_REMOTE", False)
ALERT_ALLOW_HYBRID_EUROPE = env_bool("ALERT_ALLOW_HYBRID_EUROPE", True)
ALERT_ALLOW_RESTRICTED = env_bool("ALERT_ALLOW_RESTRICTED", False)
ALERT_MAX_AGE_DAYS = env_int("ALERT_MAX_AGE_DAYS", 7)
MAX_ALERTS_PER_RUN = env_int("MAX_ALERTS_PER_RUN", 10)
MAX_SR_DETAILS_PER_COMPANY = 15
MAX_WORKABLE_DETAILS_PER_COMPANY = 10

USER_AGENT = "DataJobRadar/1.8 (+https://github.com/datajob-radar)"
TIMEOUT = 15
HTTP_RETRIES = 2
MAX_WORKERS = 14

# Entreprises vérifiées et interrogées sur chaque plateforme ATS (156 boards)
SOURCES: dict[str, list[str]] = {
    "greenhouse": [
        # Data / Cloud / AI / Infra
        "databricks", "datadog", "stripe", "gitlab", "grafanalabs", "dbtlabs",
        "fivetran", "cloudflare", "elastic", "mongodb", "canonical", "contentful",
        "adyen", "airbyte", "confluent", "anthropic", "starburst", "collibra",
        "mixpanel", "intercom", "twilio", "sentry", "scaleai", "coursera", "figma",
        "microsoftcorporation",
        # France / Suisse / Belgique / Luxembourg / Europe / Fintech / Full Remote
        "dataiku", "aircall", "algolia", "miraklfr", "shifttechnology", "capco",
        "capfigroupe", "decathlontechnology", "artefactjobs", "artefactlinkedin",
        "quberesearchandtechnologies", "getyourguide", "celonis", "cabify",
        "davinciderivatives", "flix", "remotecom", "affirm", "addepar1",
        "flowtraders", "optiverus", "alphafmcroles", "vinteden", "monzo",
        "deliveroo", "sumup", "distantjob", "nix", "opswat", "xebiacee",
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
        "hightouch-inc", "prefect", "temporal", "Neon", "Coalesce", "resend",
        "e-source", "zetta2", "ashby",
        # France / Suisse / Belgique / Europe / Remote
        "mistral.ai", "doctolib", "qonto", "pennylane", "backmarket", "joko",
        "alan", "pigment", "ledger", "sorare", "amo", "dust", "poolside",
        "blp-digital", "eneba", "quantum", "ramp", "kraken.com",
        "docplanner", "paddle", "masabi", "nevis", "infinite-lambda",
        "liqid-lig", "darkroom",
    ],
    "smartrecruiters": [
        # ESN & Data (FR / LU / CH / BE / Databricks)
        "Devoteam", "Talan", "OCTOTechnology", "SopraSteria1", "Wavestone1",
        "Inetum2", "NEXTON", "Sia", "Scalian", "ALTEN", "EVERIENCE", "Meritis",
        "ADVENS", "PublicisGroupe", "ZuhlkeEngineeringAG", "Netcompany1",
        # Grands groupes & Tech
        "Iliad-Free", "Criteo", "Veolia", "Eurofins", "BoschGroup", "Ubisoft2",
        "AccorCorpo", "Visa", "NCS3",
    ],
    "recruitee": [
        "intescia", "enersee", "adesso1", "igh",
        "channable", "vertuoza", "qualifyzegmbh",
    ],
    "workable": [
        "huggingface", "exotec", "itecor", "intetics-2", "european-dynamics",
        "and-digital", "niva-health-2",
    ],
}

# Dictionnaire de noms propres pour les slugs moins lisibles
COMPANY_NAMES: dict[str, str] = {
    "gitlab": "GitLab",
    "grafanalabs": "Grafana Labs",
    "dbtlabs": "dbt Labs",
    "mongodb": "MongoDB",
    "microsoftcorporation": "Microsoft AI",
    "getyourguide": "GetYourGuide",
    "shifttechnology": "Shift Technology",
    "capfigroupe": "CAPFI",
    "decathlontechnology": "Decathlon Technology",
    "quberesearchandtechnologies": "Qube Research & Technologies",
    "davinciderivatives": "Da Vinci",
    "flix": "Flix",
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
    "sumup": "SumUp",
    "distantjob": "DistantJob",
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
    "hightouch-inc": "Hightouch",
    "Coalesce": "Coalesce",
    "Neon": "Neon",
    "resend": "Resend",
    "eneba": "Eneba",
    "blp-digital": "BLP Digital",
    "ledger": "Ledger",
    "sorare": "Sorare",
    "quantum": "Quantum",
    "mistral.ai": "Mistral AI",
    "nevis": "Nevis Wealth",
    "infinite-lambda": "Infinite Lambda",
    "liqid-lig": "LIQID",
    "e-source": "E Source",
    "zetta2": "ZettaSquared",
    "OCTOTechnology": "OCTO Technology",
    "SopraSteria1": "Sopra Steria",
    "Wavestone1": "Wavestone",
    "Inetum2": "Inetum",
    "NEXTON": "NEXTON",
    "Veolia": "Veolia",
    "Sia": "Sia",
    "ALTEN": "ALTEN",
    "EVERIENCE": "Everience",
    "ZuhlkeEngineeringAG": "Zühlke",
    "Netcompany1": "Netcompany",
    "Iliad-Free": "Iliad / Free",
    "BoschGroup": "Bosch",
    "Ubisoft2": "Ubisoft",
    "PublicisGroupe": "Publicis Groupe",
    "AccorCorpo": "Accor",
    "NCS3": "NCS",
    "intescia": "Intescia",
    "enersee": "Enersee",
    "adesso1": "adesso",
    "igh": "IG&H",
    "qualifyzegmbh": "Qualifyze",
    "huggingface": "Hugging Face",
    "itecor": "Itecor",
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
    r"ing[eé]nieur\s+(?:de\s+|en\s+|big\s+)?(?:data|donn[eé]es)|"
    r"databricks\s+(?:engineer|architect|consultant|developer|lead|specialist)|"
    r"spark\s+(?:engineer|architect|developer)|"
    r"etl\s+(?:engineer|developer|architect)|elt\s+(?:engineer|developer)|"
    r"data\s+pipeline\s+engineer|dataops|data\s+ops|"
    r"data\s+tech\s+lead|tech\s+lead\s+data|"
    r"head\s+of\s+data|vp\s+(?:of\s+)?data|data\s+lead)\b",
    re.I,
)

# Exclusions absolues : rôles hors cible même si un mot-clé Data figure dans le titre
HARD_EXCLUDE_TITLE_RE = re.compile(
    r"\b(support\s+engineer(?:ing)?|customer\s+support|technical\s+support|"
    r"customer\s+success|account\s+executive|account\s+manager|"
    r"sales\s+(?:engineer|rep|representative|manager|director|development|ops|operations)|"
    r"pre[- ]?sales|business\s+development|sdr|bdr|"
    r"data\s+protection|data\s+entry|data\s+label(?:er|ing)|data\s+annotat\w*|"
    r"data\s+cent(?:er|re))\b",
    re.I,
)

# Exclusions métier appliquées uniquement si le titre n'est pas un rôle Data Engineer explicite
# (préserve "Senior Data Engineer - Marketing", "Analytics Engineer - FP&A", "Data Engineer, HR"...)
SOFT_EXCLUDE_TITLE_RE = re.compile(
    r"\b(marketing|recruiter|recruiting|talent\s+acquisition|people\s+partner|"
    r"human\s+resources|\bhr\b|legal|counsel|attorney|paralegal|privacy|"
    r"office\s+manager|executive\s+assistant|finance\s+manager|accountant|"
    r"accounting|payroll|procurement|fp&a|communications|copywriter|"
    r"product\s+designer|ux\s+designer|ui\s+designer|graphic\s+designer|"
    r"brand\s+manager|events?\s+manager|workplace|facilities)\b",
    re.I,
)

# Indice de titre technique exigé lorsqu'un poste est repêché uniquement via sa description
TECH_TITLE_HINT_RE = re.compile(
    r"\b(engineer(?:ing)?|developer|architect|architecte|lead|staff|principal|"
    r"platform|backend|back[- ]?end|software|cloud|devops|sre|infrastructure|"
    r"consultant|ing[eé]nieur|d[eé]veloppeur|specialist|scientist|analyst)\b",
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

STRONG_DE_STACK_RE = re.compile(
    r"\b(pyspark|apache\s+spark|spark\s+(?:sql|streaming|structured|core|ml|mllib|"
    r"session|dataframe|submit|jobs?|pipelines?|clusters?|workloads?|engine|"
    r"optimization|scala|python)|delta\s+lake|delta\s+live\s+tables|unity\s+catalog|"
    r"medallion\s+architecture)\b",
    re.I,
)

# Ne compte "Databricks" comme stack technique que s'il est employé en tant qu'outil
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
    r"t[eé]l[eé]travail\s+hybride|travail\s+hybride|"
    r"(?:1|2|3|4|one|two|three|four)(?:\s*[-–to/à]\s*(?:2|3|4|four))?\s*"
    r"(?:days?|x|jours?|j)\s*(?:a|per|par|\/)?\s*(?:week|semaine)?\s*"
    r"(?:in|at|on|au|sur|de)\s*(?:the\s+|our\s+)?(?:office|bureau|site|t[eé]l[eé]travail)|"
    r"(?:1|2|3|4)(?:\s*[-–à]\s*(?:2|3|4))?\s*(?:jours?|j)\s*"
    r"(?:\/\s*(?:semaine|week)|de\s+(?:t[eé]l[eé]travail|sur\s+site|au\s+bureau)))\b",
    re.I,
)
NEGOTIABLE_RE = re.compile(
    r"\b(remote[- ]?friendly|flexible\s+working|work\s+from\s+home\s+optional|"
    r"t[eé]l[eé]travail\s+(?:possible|occasionnel|flexible|partiel)|"
    r"remote\s+possible|remote\s+negotiable|[aà]\s+n[eé]gocier)\b",
    re.I,
)
FULL_REMOTE_RE = re.compile(
    r"\b(full[- ]?remote|100\s*%\s*(?:remote|t[eé]l[eé]travail|distanciel)|"
    r"fully\s+remote|full\s+t[eé]l[eé]travail|en\s+distanciel\s+total|"
    r"t[eé]l[eé]travail\s+(?:total|complet|int[eé]gral)|travail\s+[aà]\s+distance|"
    r"remote[- ]?first|remote\s+(?:only|anywhere|worldwide|europe|eu|emea|france|uk|germany|spain|global))\b",
    re.I,
)
US_ONLY_RE = re.compile(
    r"\b(us[\s-]*only|united\s+states\s+only|usa\s+only|san\s+francisco|new\s+york|"
    r"austin|seattle|boston|chicago|california|texas|north\s+america\s+only|"
    r"americas\s+only|canada\s+only|united\s+states)\b",
    re.I,
)

# Pays/villes Europe (sans "global/worldwide" pour éviter "Global Data Engineer — San Francisco")
_EU_CORE_PLACES = (
    r"europe|emea|\beu\b|"
    r"france|paris(?!\s*,?\s*(?:tx|texas))|lyon|marseille|toulouse|nantes|lille|bordeaux|"
    r"nice|strasbourg|rennes|montpellier|grenoble|sophia\s+antipolis|nanterre|courbevoie|"
    r"levallois|boulogne-billancourt|la\s+d[eé]fense|[iî]le[- ]de[- ]france|"
    r"switzerland|suisse|schweiz|zurich|z[uü]rich|geneva|gen[eè]ve|lausanne|basel|b[aâ]le|bern|berne|zug|"
    r"luxembourg|kirchberg|esch-sur-alzette|"
    r"belgium|belgique|belgi[eë]|brussels|bruxelles|antwerp|anvers|ghent|gand|li[eè]ge|leuven|flanders|"
    r"germany|deutschland|berlin|munich|m[uü]nchen|frankfurt|hamburg|"
    r"netherlands|holland|amsterdam|rotterdam|utrecht|eindhoven|"
    r"united\s+kingdom|\buk\b|london|manchester|edinburgh|ireland|dublin|"
    r"spain|espa[nñ]a|madrid|barcelona|portugal|lisbon|porto|"
    r"italy|milan|milano|rome|austria|vienna|wien|"
    r"poland|warsaw|krakow|wroclaw|gdansk|"
    r"sweden|stockholm|denmark|copenhagen|norway|oslo|finland|helsinki|"
    r"czech|prague|romania|bucharest|hungary|budapest|estonia|tallinn|lithuania|vilnius|"
    r"greece|athens|croatia|slovakia|slovenia|bulgaria|latvia|malta|cyprus"
)
EU_TITLE_SAFE_RE = re.compile(rf"\b({_EU_CORE_PLACES})\b", re.I)
EU_LOCATION_RE = re.compile(rf"\b({_EU_CORE_PLACES}|worldwide|anywhere|global)\b", re.I)

TARGET_HYBRID_HUB_RE = re.compile(
    r"\b(france|paris(?!\s*,?\s*(?:tx|texas))|lyon|marseille|toulouse|nantes|lille|bordeaux|"
    r"nice|strasbourg|rennes|montpellier|grenoble|sophia\s+antipolis|nanterre|courbevoie|"
    r"levallois|boulogne-billancourt|la\s+d[eé]fense|[iî]le[- ]de[- ]france|"
    r"switzerland|suisse|schweiz|zurich|z[uü]rich|geneva|gen[eè]ve|lausanne|basel|b[aâ]le|bern|berne|zug|"
    r"luxembourg|kirchberg|esch-sur-alzette|"
    r"belgium|belgique|belgi[eë]|brussels|bruxelles|antwerp|anvers|ghent|gand|li[eè]ge|leuven|flanders)\b",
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
def _read_response_text(resp) -> str:
    """Lit une réponse HTTP en gérant la compression gzip si présente."""
    raw = resp.read()
    if resp.headers.get("Content-Encoding", "").lower() == "gzip" or raw[:2] == b"\x1f\x8b":
        try:
            raw = gzip.decompress(raw)
        except Exception:
            pass
    return raw.decode("utf-8", errors="replace")


def http_request_text(
    url: str,
    *,
    method: str = "GET",
    data: bytes | None = None,
    headers: dict[str, str] | None = None,
    retries: int = HTTP_RETRIES,
) -> str:
    """Requête HTTP(S) résiliente avec gzip et retry automatique sur 429 / 5xx / timeout."""
    req_headers = {
        "User-Agent": USER_AGENT,
        "Accept": "application/json, application/xml, text/xml, */*",
        "Accept-Encoding": "gzip",
    }
    if headers:
        req_headers.update(headers)

    last_err: Exception | None = None
    for attempt in range(retries + 1):
        req = urllib.request.Request(url, data=data, headers=req_headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
                return _read_response_text(resp)
        except urllib.error.HTTPError as e:
            last_err = e
            if e.code in (429, 500, 502, 503, 504) and attempt < retries:
                retry_after = e.headers.get("Retry-After") if e.headers else None
                try:
                    wait = min(5.0, float(retry_after)) if retry_after else (0.7 * (attempt + 1))
                except ValueError:
                    wait = 0.7 * (attempt + 1)
                time.sleep(wait)
                continue
            raise
        except Exception as e:
            last_err = e
            if attempt < retries:
                time.sleep(0.5 * (attempt + 1))
                continue
            raise
    raise last_err or RuntimeError("Échec HTTP")


def http_get_text(url: str, headers: dict[str, str] | None = None) -> str:
    """Effectue une requête GET HTTP et renvoie le corps décodé en UTF-8."""
    return http_request_text(url, method="GET", headers=headers)


def http_get_json(url: str, headers: dict[str, str] | None = None):
    """Effectue une requête GET HTTP et parse la réponse JSON."""
    return json.loads(http_get_text(url, headers=headers))


def http_post_json(url: str, payload: dict, headers: dict[str, str] | None = None):
    """Effectue une requête POST JSON et parse la réponse JSON."""
    hdrs = {"Content-Type": "application/json"}
    if headers:
        hdrs.update(headers)
    body = json.dumps(payload).encode("utf-8")
    return json.loads(http_request_text(url, method="POST", data=body, headers=hdrs))


def strip_html(raw: str) -> str:
    """
    Décode itérativement les entités HTML (corrige le double-encodage Greenhouse
    de type &lt;div&gt; et &amp;nbsp;), puis supprime proprement les balises HTML.
    """
    if not raw:
        return ""
    s = str(raw)
    for _ in range(3):
        unescaped = html.unescape(s)
        if unescaped == s:
            break
        s = unescaped
    s = re.sub(r"<!--.*?-->", " ", s, flags=re.S)
    s = re.sub(r"<(script|style)\b[^>]*>.*?</\1>", " ", s, flags=re.I | re.S)
    s = re.sub(r"<br\s*/?>|</(?:p|div|li|h[1-6]|tr)>", "\n", s, flags=re.I)
    s = re.sub(r"<li\b[^>]*>", "- ", s, flags=re.I)
    s = re.sub(r"</?[a-zA-Z!][a-zA-Z0-9:-]*(?:\s[^<>]*)?/?>", " ", s)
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


def format_salary_range(
    v_min: object,
    v_max: object,
    currency: str = "",
    *,
    suffix: str = "",
    prefix_currency: bool = False,
) -> str:
    """Formate proprement une fourchette salariale sans 'None' ni tiret orphelin."""
    def _clean_num(v: object) -> str:
        if v is None or isinstance(v, bool):
            return ""
        if isinstance(v, (int, float)):
            iv = int(round(v))
            return f"{iv:,}" if iv > 0 else ""
        s = str(v).strip()
        if not s or s.lower() == "none":
            return ""
        try:
            fv = float(s.replace(",", "").replace(" ", ""))
            iv = int(round(fv))
            return f"{iv:,}" if iv > 0 else ""
        except ValueError:
            return s

    s_min = _clean_num(v_min)
    s_max = _clean_num(v_max)
    if not s_min and not s_max:
        return ""
    if s_min and s_max and s_min != s_max:
        rng = f"{s_min}-{s_max}"
    else:
        rng = s_min or s_max

    cur = (currency or "").strip()
    suf = (suffix or "").strip()
    if prefix_currency and cur:
        sep = "" if cur in ("$", "€", "£") else " "
        return f"{cur}{sep}{rng}{suf}".strip()
    return f"{rng}{f' {cur}' if cur else ''}{suf}".strip()


def is_valid_url(url: object) -> bool:
    """Vérifie qu'une URL est bien en http(s) et que son domaine n'est pas sur liste noire."""
    if not url or not isinstance(url, str):
        return False
    cleaned = url.strip()
    parsed = urllib.parse.urlparse(cleaned)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        return False
    netloc_low = parsed.netloc.lower()
    if any(bad in netloc_low for bad in BLACKLIST_DOMAINS):
        return False
    return True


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
    """Convertit un timestamp (s/ms ou chaîne numérique), ISO ou RFC 2822 en ISO-8601 UTC."""
    if val is None or val == "" or isinstance(val, bool):
        return None
    now_limit = datetime.now(timezone.utc) + timedelta(days=2)

    def _finalize(dt: datetime) -> str | None:
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        dt_utc = dt.astimezone(timezone.utc)
        if dt_utc.year < 2018 or dt_utc > now_limit:
            return None
        return dt_utc.isoformat()

    if isinstance(val, (int, float)):
        ts = val / 1000.0 if val > 10_000_000_000 else float(val)
        try:
            return _finalize(datetime.fromtimestamp(ts, tz=timezone.utc))
        except Exception:
            return None

    s = str(val).strip()
    if re.fullmatch(r"\d{10,13}", s):
        num = float(s)
        ts = num / 1000.0 if num > 10_000_000_000 else num
        try:
            return _finalize(datetime.fromtimestamp(ts, tz=timezone.utc))
        except Exception:
            return None
    try:
        return _finalize(datetime.fromisoformat(s.replace("Z", "+00:00")))
    except Exception:
        try:
            return _finalize(parsedate_to_datetime(s))
        except Exception:
            return None


def decode_mongo_objectid_date(obj_id: object) -> str | None:
    """Extrait la vraie date de création d'un ObjectId MongoDB (8 premiers caractères hex)."""
    if not isinstance(obj_id, str) or not re.fullmatch(r"[0-9a-fA-F]{24}", obj_id):
        return None
    try:
        return parse_iso_date(int(obj_id[:8], 16))
    except Exception:
        return None


def has_databricks_tech(title: str, desc: str, company: str) -> bool:
    """Détecte l'usage technique de Databricks sans être trompé par la société Databricks."""
    if re.search(r"\bdatabricks\b", title, re.I):
        if HARD_EXCLUDE_TITLE_RE.search(title):
            return False
        if not STRONG_DATA_TITLE_RE.search(title) and SOFT_EXCLUDE_TITLE_RE.search(title):
            return False
        return True
    if company.strip().lower() == "databricks":
        return bool(
            re.search(
                r"\bdatabricks\s+(?:sql|workflows?|clusters?|dlt|delta|unity|asset\s+bundles?|connect|photon|runtime)\b",
                desc,
                re.I,
            )
        )
    return bool(DATABRICKS_TECH_RE.search(desc))


def has_genuine_data_stack(title: str, desc: str, company: str) -> bool:
    """
    Repêche les postes techniques sans 'Data' dans le titre uniquement s'ils ont un titre
    d'ingénierie/tech ET une stack Data crédible hors présentation interne de l'éditeur
    (évite les faux positifs 'About us' chez Airbyte, Fivetran, dbt Labs, Prefect, etc.).
    """
    if not TECH_TITLE_HINT_RE.search(title):
        return False

    company_tokens = {
        tok for tok in re.findall(r"[a-z0-9]+", company.lower()) if len(tok) >= 3
    }
    signals: set[str] = set()
    for m in DATA_STACK_DESC_RE.finditer(desc):
        token = re.sub(r"\s+", " ", m.group(0).lower()).strip()
        if token in company_tokens:
            continue
        signals.add(token)
    if has_databricks_tech(title, desc, company):
        signals.add("databricks")

    if STRONG_DE_STACK_RE.search(desc):
        return True
    return len(signals) >= 2


def detect_work_mode(explicit: str, location: str, title: str, desc: str) -> str:
    """Classe le mode de travail : full_remote, negotiable, hybrid, onsite ou unknown."""
    exp = (explicit or "").lower().strip().replace(" ", "_")
    loc_title = f"{location} {title}"
    full = f"{loc_title} {desc}"

    if NON_REMOTE_RE.search(loc_title):
        return "onsite"
    if exp in ("hybrid", "partly_remote") or HYBRID_RE.search(loc_title):
        return "hybrid"
    if exp in ("remote", "remote_only", "fully_remote"):
        return "hybrid" if HYBRID_RE.search(desc) else "full_remote"
    if FULL_REMOTE_RE.search(full) and not NON_REMOTE_RE.search(full):
        if HYBRID_RE.search(full) and not re.search(
            r"\b(100\s*%\s*(?:remote|t[eé]l[eé]travail|distanciel)|full[- ]?remote|fully\s+remote|remote[- ]?first)\b",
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
    if exp in ("onsite", "on-site", "on_site", "office") or re.search(
        r"\b(on[- ]?site|onsite|in[- ]?office|office[- ]?based|pr[eé]sentiel|sur\s+site\s+uniquement)\b",
        full,
        re.I,
    ) or NON_REMOTE_RE.search(full):
        return "onsite"
    return "unknown"


def quick_score(job: dict) -> tuple[int, bool, bool]:
    """
    Calcule un score rapide (0-99) pour filtrer les alertes Telegram / Discord.
    Retourne : (score, is_target_geo_mode, is_restricted).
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
        (r"\bci\s*/\s*cd\b", 3),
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

    # 4. Mode de travail & proximité géographique FR / CH / LU / BE / Europe (max 12 pts)
    wm = detect_work_mode(job.get("explicitWorkMode", ""), location, title, desc)
    is_target_hub = bool(TARGET_HYBRID_HUB_RE.search(loc_title))
    if wm == "full_remote":
        score += 12
    elif wm == "negotiable":
        score += 9 if is_target_hub else 8
    elif wm == "hybrid":
        score += 8 if is_target_hub else 6
    elif wm == "unknown":
        score += 4 if is_target_hub else 3

    # 5. Détection des blocages (résidence hors FR en remote, allemand/néerlandais requis, junior)
    is_restricted = is_junior
    if wm == "full_remote":
        clause_match = RESTRICTED_CLAUSE_RE.search(full)
        if clause_match:
            clause = clause_match.group(1)
            if RESTRICTED_COUNTRY_RE.search(clause) and not re.search(
                r"\b(france|worldwide|anywhere|europe|eu|emea)\b", clause, re.I
            ):
                is_restricted = True
        if RESTRICTED_LOC_RE.search(location) and not re.search(
            r"\b(france|fr|europe|emea|eu|worldwide|anywhere)\b", location, re.I
        ):
            is_restricted = True
    if LANG_DE_NL_RE.search(full):
        is_restricted = True

    # "worldwide|anywhere|global" n'est évalué que sur la localisation (évite "Global Data Engineer — San Francisco")
    is_europe_loc = bool(EU_LOCATION_RE.search(location) or EU_TITLE_SAFE_RE.search(title))
    is_us_only = bool(US_ONLY_RE.search(loc_title) and not is_europe_loc)
    is_remote_eu = (wm == "full_remote") and not is_us_only
    is_hybrid_eu = (wm in ("hybrid", "negotiable")) and is_europe_loc and not is_us_only

    if ALERT_REQUIRE_REMOTE:
        is_target_geo_mode = is_remote_eu
    elif ALERT_ALLOW_HYBRID_EUROPE:
        is_target_geo_mode = is_remote_eu or is_hybrid_eu
    else:
        is_target_geo_mode = not is_us_only

    return min(99, score), is_target_geo_mode, is_restricted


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

    # 1. Exclusions absolues (Support, Sales, Data Center, Data Protection, Data Entry...)
    if HARD_EXCLUDE_TITLE_RE.search(clean_title):
        return None

    clean_company = str(company or "Entreprise").strip()
    clean_desc = strip_html(str(description or ""))

    is_strong_title = bool(STRONG_DATA_TITLE_RE.search(clean_title))
    if not is_strong_title:
        # 2. Exclusions métier (Marketing, HR, Legal, FP&A...) uniquement hors titre Data Engineer
        if SOFT_EXCLUDE_TITLE_RE.search(clean_title):
            return None
        is_general_title = bool(GENERAL_DATA_TITLE_RE.search(clean_title))
        if not (is_general_title or has_genuine_data_stack(clean_title, clean_desc, clean_company)):
            return None

    clean_loc = str(location or "").strip()
    if not clean_loc:
        clean_loc = "Remote" if (explicit_wm or "").lower() == "remote" else "Non précisé"

    return {
        "sourceLabel": source_label,
        "title": clean_title,
        "company": clean_company,
        "url": str(url).strip(),
        "location": clean_loc,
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
            raw_jobs = data.get("jobs") if isinstance(data, dict) else []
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
                    for r in (raw_jobs or []) if isinstance(r, dict)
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
                        location=(r.get("categories") or {}).get("location") or (r.get("workplaceType") or ""),
                        date=r.get("createdAt"),
                        description=f"{r.get('descriptionPlain') or ''} {r.get('additionalPlain') or ''}",
                        explicit_wm=r.get("workplaceType") or "",
                    )
                    for r in data if isinstance(r, dict)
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
        raw_jobs = data.get("jobs") if isinstance(data, dict) else []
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
                for r in (raw_jobs or []) if isinstance(r, dict)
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

    for query, limit in (("data", 100), ("databricks", 50)):
        try:
            data = http_get_json(
                f"https://api.smartrecruiters.com/v1/companies/{urllib.parse.quote(slug)}"
                f"/postings?q={query}&limit={limit}"
            )
            items = data.get("content") if isinstance(data, dict) else []
            for item in (items or []):
                if not isinstance(item, dict):
                    continue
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
        desc = (
            f"{title} {(r.get('department') or {}).get('label') or ''} "
            f"{(r.get('function') or {}).get('label') or ''} {loc}"
        )
        salary = ""

        if (
            STRONG_DATA_TITLE_RE.search(title)
            and not HARD_EXCLUDE_TITLE_RE.search(title)
            and details_fetched < MAX_SR_DETAILS_PER_COMPANY
        ):
            details_fetched += 1
            try:
                det = http_get_json(
                    f"https://api.smartrecruiters.com/v1/companies/{urllib.parse.quote(slug)}/postings/{r.get('id')}"
                )
                sec = (det.get("jobAd") or {}).get("sections") or {}
                full_txt = "\n\n".join(
                    str((sec.get(k) or {}).get("text") or "")
                    for k in ("companyDescription", "jobDescription", "qualifications", "additionalInformation")
                    if (sec.get(k) or {}).get("text")
                )
                if full_txt.strip():
                    desc = full_txt
                comp = det.get("compensation") or {}
                salary = format_salary_range(comp.get("min"), comp.get("max"), str(comp.get("currency") or "EUR"))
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
        offers = data.get("offers") if isinstance(data, dict) else []
        jobs = []
        for r in (offers or []):
            if not isinstance(r, dict):
                continue
            explicit_wm = "remote" if r.get("remote") else ("hybrid" if r.get("hybrid") else ("onsite" if r.get("on_site") else ""))
            sal = format_salary_range(
                r.get("min_salary"),
                r.get("max_salary"),
                str(r.get("salary_currency") or "EUR"),
            )
            job = make_job(
                "Recruitee",
                r.get("title"),
                r.get("company_name") or format_company(slug),
                r.get("careers_url"),
                location=r.get("location") or ("Remote" if r.get("remote") else ""),
                date=r.get("published_at") or r.get("created_at"),
                description=f"{r.get('description') or ''}\n{r.get('requirements') or ''}",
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
        company = (data.get("name") if isinstance(data, dict) else None) or format_company(slug)
        raw_jobs = data.get("jobs") if isinstance(data, dict) else []
        jobs = []
        details_fetched = 0
        for r in (raw_jobs or []):
            if not isinstance(r, dict):
                continue
            title = str(r.get("title") or "")
            loc = ", ".join(x for x in (r.get("city"), r.get("country")) if x)
            if r.get("telecommuting"):
                loc = f"Remote ({loc})" if loc else "Remote"
            desc = f"{title} {r.get('department') or ''} {r.get('employment_type') or ''}"
            explicit_wm = "remote" if r.get("telecommuting") else ""

            shortcode = str(r.get("shortcode") or "").strip()
            if (
                shortcode
                and STRONG_DATA_TITLE_RE.search(title)
                and not HARD_EXCLUDE_TITLE_RE.search(title)
                and details_fetched < MAX_WORKABLE_DETAILS_PER_COMPANY
            ):
                details_fetched += 1
                try:
                    det = http_get_json(
                        f"https://apply.workable.com/api/v3/accounts/{urllib.parse.quote(slug)}/jobs/{urllib.parse.quote(shortcode)}"
                    )
                    if isinstance(det, dict):
                        full_txt = "\n\n".join(
                            str(det.get(k) or "") for k in ("description", "requirements", "benefits") if det.get(k)
                        )
                        if full_txt.strip():
                            desc = full_txt
                        wp = str(det.get("workplace") or "").lower().strip()
                        if wp in ("remote", "hybrid", "on_site", "onsite"):
                            explicit_wm = wp
                except Exception:
                    pass

            job = make_job(
                "Workable",
                title,
                company,
                r.get("url") or r.get("application_url"),
                location=loc,
                date=r.get("published_on"),
                description=desc,
                explicit_wm=explicit_wm,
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
        raw_jobs = data.get("jobs") if isinstance(data, dict) else []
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
                for r in (raw_jobs or []) if isinstance(r, dict)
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
            items = data.get("data") if isinstance(data, dict) else []
            if not items:
                break
            for r in items:
                if not isinstance(r, dict):
                    continue
                job = make_job(
                    "Arbeitnow",
                    r.get("title"),
                    r.get("company_name"),
                    r.get("url"),
                    location=r.get("location") or ("Remote Europe" if r.get("remote") else "Europe"),
                    date=r.get("created_at"),
                    description=f"{r.get('description') or ''} {' '.join(str(t) for t in (r.get('tags') or []))}",
                    explicit_wm="remote" if r.get("remote") else "",
                )
                if job:
                    out.append(job)
        except Exception as e:
            print(f"[WARN] {label} page {page}: {e}")
            break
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
            raw_jobs = data.get("jobs") if isinstance(data, dict) else []
            for r in (raw_jobs or []):
                if not isinstance(r, dict):
                    continue
                sal = format_salary_range(
                    r.get("minSalary"),
                    r.get("maxSalary"),
                    str(r.get("currency") or "USD"),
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
                    description=f"{r.get('excerpt') or ''} {r.get('description') or ''} {' '.join(cats)}",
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
            sal = format_salary_range(
                r.get("salary_min"),
                r.get("salary_max"),
                "$",
                prefix_currency=True,
            )
            tags = [str(t) for t in (r.get("tags") or []) if t]
            job = make_job(
                "RemoteOK",
                r.get("position"),
                r.get("company"),
                raw_url,
                location=r.get("location") or "Remote Worldwide",
                date=r.get("date"),
                description=f"{r.get('description') or ''} {' '.join(tags)}",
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
                    description=f"{r.get('description') or ''} {r.get('tags') or ''}",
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
    slug_tag = re.sub(r"[^a-z0-9]+", "-", source_label.lower()).strip("-")
    label = f"api:{slug_tag}"
    out: list[dict] = []
    wm_map = {"remote": "remote", "hybrid": "hybrid", "office": "onsite"}
    try:
        data = http_get_json(api_url)
        for r in (data if isinstance(data, list) else []):
            if not isinstance(r, dict):
                continue
            job_url_slug = str(r.get("jobUrl") or "").strip()
            if not job_url_slug:
                continue
            full_url = job_url_slug if job_url_slug.startswith("http") else f"{base_url}/jobs/{job_url_slug.lstrip('/')}"
            sal = format_salary_range(
                r.get("annualSalaryFrom"),
                r.get("annualSalaryTo"),
                cur,
                prefix_currency=True,
            )
            techs = [str(t) for t in (r.get("technologies") or []) if t]
            real_created = decode_mongo_objectid_date(r.get("_id")) or r.get("activeFrom")
            job = make_job(
                source_label,
                r.get("name"),
                r.get("company"),
                full_url,
                location=f"{r.get('city') or country}, {country}",
                date=real_created,
                updated_at=r.get("activeFrom"),
                description=f"{r.get('name') or ''} {' '.join(techs)}",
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
                region = (item.findtext("region") or "").strip()
                loc = f"Remote ({region})" if region else "Remote"
                job = make_job(
                    "We Work Remotely",
                    title,
                    company,
                    item.findtext("link") or "",
                    location=loc,
                    date=item.findtext("pubDate"),
                    description=item.findtext("description") or "",
                    explicit_wm="remote",
                )
                if job:
                    out.append(job)
        except Exception as e:
            print(f"[WARN] {label} ({rss_url}): {e}")
    return label, out


def fetch_berlinstartupjobs_rss() -> tuple[str, list[dict]]:
    """Flux RSS Engineering de BerlinStartupJobs (Europe / DACH, nombreux postes Remote & Hybrides)."""
    label = "api:berlinstartupjobs"
    out: list[dict] = []
    try:
        xml_txt = http_get_text("https://berlinstartupjobs.com/engineering/feed/")
        root = ET.fromstring(xml_txt)
        for item in root.findall("./channel/item")[:80]:
            raw_title = (item.findtext("title") or "").strip()
            parts = raw_title.split("//", 1)
            title = parts[0].strip()
            company = parts[1].strip() if len(parts) > 1 else "Startup Europe"
            job = make_job(
                "BerlinStartupJobs",
                title,
                company,
                item.findtext("link") or "",
                location="Berlin, Germany (Europe)",
                date=item.findtext("pubDate"),
                description=item.findtext("description") or "",
            )
            if job:
                out.append(job)
    except Exception as e:
        print(f"[WARN] {label}: {e}")
    return label, out


def fetch_nofluffjobs() -> tuple[str, list[dict]]:
    """API publique NoFluffJobs Europe (salaires transparents + remote / hybride)."""
    label = "api:nofluffjobs"
    out: list[dict] = []
    for criteria in ("category=data", "databricks"):
        try:
            data = http_post_json(
                "https://nofluffjobs.com/api/search/posting?region=eu&pageTo=1",
                {"criteria": criteria},
                headers={"Accept": "application/json"},
            )
            postings = data.get("postings") if isinstance(data, dict) else []
            for r in (postings or [])[:120]:
                if not isinstance(r, dict):
                    continue
                slug = str(r.get("url") or "").strip()
                if not slug:
                    continue
                job_url = slug if slug.startswith("http") else f"https://nofluffjobs.com/job/{slug.lstrip('/')}"
                sal_obj = r.get("salary") if isinstance(r.get("salary"), dict) else {}
                s_cur = str(sal_obj.get("currency") or "EUR").upper()
                s_type = str(sal_obj.get("type") or "").strip()
                sal = format_salary_range(
                    sal_obj.get("from"),
                    sal_obj.get("to"),
                    s_cur,
                    suffix=f" ({s_type})" if s_type else "",
                )

                loc_obj = r.get("location") if isinstance(r.get("location"), dict) else {}
                places = [
                    str(p.get("city") or "").strip()
                    for p in (loc_obj.get("places") or [])
                    if isinstance(p, dict) and p.get("city")
                ]
                is_full_remote = bool(r.get("fullyRemote") or loc_obj.get("fullyRemote"))
                is_hybrid = bool(loc_obj.get("hybridDesc"))
                loc_str = (
                    f"Remote Europe ({', '.join(places[:3])})"
                    if is_full_remote and places
                    else ("Remote Europe" if is_full_remote else (", ".join(places[:3]) or "Europe"))
                )
                tiles_obj = r.get("tiles") if isinstance(r.get("tiles"), dict) else {}
                tiles = [
                    str(v.get("value") or "")
                    for v in (tiles_obj.get("values") or [])
                    if isinstance(v, dict) and v.get("value")
                ]
                job = make_job(
                    "NoFluffJobs (EU)",
                    r.get("title"),
                    r.get("name") or "Entreprise",
                    job_url,
                    location=loc_str,
                    date=r.get("posted") or r.get("renewed"),
                    updated_at=r.get("renewed"),
                    description=f"{r.get('title') or ''} {' '.join(tiles)}",
                    salary=sal,
                    explicit_wm="remote" if is_full_remote else ("hybrid" if is_hybrid else ""),
                )
                if job:
                    out.append(job)
            time.sleep(0.25)
        except Exception as e:
            print(f"[WARN] {label} ({criteria}): {e}")
    return label, out


def fetch_justjoin() -> tuple[str, list[dict]]:
    """
    API active JustJoin.it (proxy same-origin /api/candidate-api/offers —
    NB : api.justjoin.it renvoie 503 côté externe).
    Offres tech & Data Europe Remote / Hybride avec salaires transparents.
    """
    label = "api:justjoin"
    out: list[dict] = []
    seen_slugs: set[str] = set()
    wm_map = {"remote": "remote", "partly_remote": "hybrid", "hybrid": "hybrid", "office": "onsite"}

    for offset in (0, 100, 200):
        url = f"https://justjoin.it/api/candidate-api/offers?from={offset}&itemsCount=100"
        try:
            data = http_get_json(url, headers={"Accept": "application/json"})
            if isinstance(data, dict):
                items = data.get("data") or []
            elif isinstance(data, list):
                items = data
            else:
                items = []
            if not items:
                break

            for r in items:
                if not isinstance(r, dict):
                    continue
                slug = str(r.get("slug") or r.get("id") or "").strip()
                if not slug or slug in seen_slugs:
                    continue
                seen_slugs.add(slug)

                title = str(r.get("title") or "")
                skills_raw = r.get("requiredSkills") or r.get("skills") or []
                skills = [
                    str(s.get("name") or "") if isinstance(s, dict) else str(s)
                    for s in skills_raw if s
                ]
                cat = str(r.get("markerIcon") or r.get("marker_icon") or "").lower()
                if cat not in ("data", "python", "scala", "analytics") and not (
                    STRONG_DATA_TITLE_RE.search(title) or GENERAL_DATA_TITLE_RE.search(title)
                ):
                    continue

                sal = ""
                emp_list = r.get("employmentTypes") or r.get("employment_types") or []
                for emp in emp_list:
                    if not isinstance(emp, dict):
                        continue
                    s_obj = emp.get("salary") if isinstance(emp.get("salary"), dict) else emp
                    cur = str(s_obj.get("currency") or "EUR").upper()
                    unit = str(s_obj.get("unit") or "month").lower()
                    suffix = {"hour": "/hour", "day": "/day", "year": "", "month": "/month"}.get(unit, f"/{unit}")
                    sal = format_salary_range(s_obj.get("from"), s_obj.get("to"), cur, suffix=suffix)
                    if sal:
                        break

                wp = str(r.get("workplaceType") or r.get("workplace_type") or "").lower()
                city = str(r.get("city") or "").strip()
                country = str(r.get("countryCode") or r.get("country_code") or "EU").upper()
                loc_str = (
                    f"Remote ({city or country}, Europe)"
                    if wp == "remote"
                    else ", ".join(x for x in (city, country) if x)
                )
                job = make_job(
                    "JustJoin.it (EU)",
                    title,
                    r.get("companyName") or r.get("company_name"),
                    f"https://justjoin.it/job-offer/{urllib.parse.quote(slug)}",
                    location=loc_str,
                    date=r.get("publishedAt") or r.get("published_at"),
                    description=f"{title} {' '.join(skills)}",
                    salary=sal,
                    explicit_wm=wm_map.get(wp, ""),
                )
                if job:
                    out.append(job)
            time.sleep(0.25)
        except Exception as e:
            print(f"[WARN] {label} (from={offset}): {e}")
            break
    return label, out


def fetch_hackernews_hiring() -> tuple[str, list[dict]]:
    """Récupère les offres Data Engineering du dernier fil mensuel « Ask HN: Who is hiring? »."""
    label = "api:hackernews"
    out: list[dict] = []
    try:
        stories = http_get_json(
            "https://hn.algolia.com/api/v1/search_by_date"
            "?tags=story,author_whoishiring&query=Who%20is%20hiring&hitsPerPage=3"
        )
        story_id = None
        for hit in (stories.get("hits") or []) if isinstance(stories, dict) else []:
            if isinstance(hit, dict) and "who is hiring" in str(hit.get("title") or "").lower():
                story_id = hit.get("objectID")
                break
        if not story_id:
            return label, []

        comments = http_get_json(
            f"https://hn.algolia.com/api/v1/search_by_date"
            f"?tags=comment,story_{urllib.parse.quote(str(story_id))}&hitsPerPage=200"
        )
        for c in (comments.get("hits") or []) if isinstance(comments, dict) else []:
            if not isinstance(c, dict) or str(c.get("parent_id")) != str(story_id):
                continue
            raw_txt = c.get("comment_text") or ""
            clean = strip_html(raw_txt)
            if not clean:
                continue
            first_line = clean.splitlines()[0].strip()
            parts = [p.strip() for p in first_line.split("|") if p.strip()]
            company = parts[0][:80] if parts else "HN Company"
            title = parts[1][:120] if len(parts) > 1 else first_line[:120]
            loc = " | ".join(parts[2:4])[:120] if len(parts) > 2 else ""

            # Évite que le mot "global" dans le corps d'un post US passe le filtre Europe
            if not (
                EU_LOCATION_RE.search(first_line)
                or EU_TITLE_SAFE_RE.search(clean)
                or re.search(r"\bremote\b", first_line, re.I)
            ):
                continue
            job = make_job(
                "HN Who is Hiring",
                title,
                company,
                f"https://news.ycombinator.com/item?id={c.get('objectID')}",
                location=loc or "Remote",
                date=c.get("created_at"),
                description=clean,
                explicit_wm="remote" if re.search(r"\bremote\b", first_line, re.I) else "",
            )
            if job:
                out.append(job)
    except Exception as e:
        print(f"[WARN] {label}: {e}")
    return label, out


# Marchés européens officiellement couverts par l'API Adzuna (gratuit sur developer.adzuna.com)
ADZUNA_MARKETS: tuple[tuple[str, str, str], ...] = (
    ("fr", "France", "EUR"),
    ("ch", "Switzerland", "CHF"),
    ("be", "Belgium", "EUR"),
    ("nl", "Netherlands", "EUR"),
    ("de", "Germany", "EUR"),
    ("gb", "United Kingdom", "GBP"),
    ("at", "Austria", "EUR"),
    ("es", "Spain", "EUR"),
    ("it", "Italy", "EUR"),
    ("pl", "Poland", "PLN"),
)


def fetch_adzuna_europe() -> tuple[str, list[dict]]:
    """
    Connecteur optionnel Adzuna Europe (FR, CH, BE, NL, DE, UK, AT, ES, IT, PL).
    Activation : secrets ADZUNA_APP_ID et ADZUNA_APP_KEY (developer.adzuna.com).
    Économie du quota gratuit (2 500 req/mois) : tourne 1 créneau cron sur 2 (toutes les 6h,
    soit ~1 240 req/mois) et conserve les offres récentes du cache entre deux passages.
    """
    label = "api:adzuna"
    app_id = os.getenv("ADZUNA_APP_ID", "").strip()
    app_key = os.getenv("ADZUNA_APP_KEY", "").strip()
    if not app_id or not app_key:
        return label, []

    now_utc = datetime.now(timezone.utc)
    is_manual = os.getenv("GITHUB_EVENT_NAME", "").strip().lower() == "workflow_dispatch"
    if not is_manual and (now_utc.hour % 6) >= 3:
        cached = load_cached_jobs_by_prefix("Adzuna", days=7)
        print(
            f"[INFO] {label}: pause quota (1 run/2, créneau {now_utc.hour:02d}h UTC) — "
            f"{len(cached)} offre(s) récente(s) conservée(s) depuis le cache."
        )
        return label, cached

    out: list[dict] = []
    for code, country_name, currency in ADZUNA_MARKETS:
        params = urllib.parse.urlencode({
            "app_id": app_id,
            "app_key": app_key,
            "results_per_page": "50",
            "what": "data engineer",
            "sort_by": "date",
            "max_days_old": "30",
        })
        url = f"https://api.adzuna.com/v1/api/jobs/{code}/search/1?{params}&content-type=application/json"
        try:
            data = http_get_json(url)
            results = data.get("results") if isinstance(data, dict) else []
            for r in (results or []):
                if not isinstance(r, dict):
                    continue
                loc_raw = str((r.get("location") or {}).get("display_name") or "").strip()
                if loc_raw and country_name.lower() not in loc_raw.lower():
                    loc = f"{loc_raw}, {country_name}"
                else:
                    loc = loc_raw or country_name

                sal = ""
                if r.get("salary_is_predicted") in (0, "0", False, None):
                    s_min = r.get("salary_min")
                    s_max = r.get("salary_max")
                    if isinstance(s_min, (int, float)) or isinstance(s_max, (int, float)):
                        v_min = int(s_min) if isinstance(s_min, (int, float)) and s_min > 0 else 0
                        v_max = int(s_max) if isinstance(s_max, (int, float)) and s_max > 0 else v_min
                        if v_max > 0:
                            rng = f"{v_min:,}-{v_max:,}" if v_min and v_min != v_max else f"{v_max:,}"
                            sal = f"{rng} {currency}"

                job = make_job(
                    f"Adzuna ({code.upper()})",
                    r.get("title"),
                    (r.get("company") or {}).get("display_name") or "Entreprise",
                    r.get("redirect_url"),
                    location=loc,
                    date=r.get("created"),
                    description=r.get("description") or "",
                    salary=sal,
                )
                if job:
                    out.append(job)
            time.sleep(0.25)
        except urllib.error.HTTPError as e:
            if e.code in (401, 403):
                print(f"[WARN] {label} HTTP {e.code} : vérifiez ADZUNA_APP_ID / ADZUNA_APP_KEY.")
                break
            if e.code == 429:
                print(f"[WARN] {label} HTTP 429 : limite Adzuna atteinte — arrêt sur ce run.")
                break
            print(f"[WARN] {label} HTTP {e.code} ({code})")
        except Exception as e:
            print(f"[WARN] {label} ({code}): {e}")

    return label, out


def fetch_france_travail() -> tuple[str, list[dict]]:
    """
    Connecteur optionnel API Offres d'emploi v2 de France Travail (100 % France).
    Activation : secrets FRANCE_TRAVAIL_CLIENT_ID et FRANCE_TRAVAIL_CLIENT_SECRET (francetravail.io).
    """
    label = "api:france-travail"
    client_id = os.getenv("FRANCE_TRAVAIL_CLIENT_ID", "").strip()
    client_secret = os.getenv("FRANCE_TRAVAIL_CLIENT_SECRET", "").strip()
    if not client_id or not client_secret:
        return label, []

    try:
        token_body = urllib.parse.urlencode({
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": client_secret,
            "scope": "api_offresdemploiv2 o2dsoffre",
        }).encode("utf-8")
        token_raw = http_request_text(
            "https://entreprise.francetravail.fr/connexion/oauth2/access_token?realm=/partenaire",
            method="POST",
            data=token_body,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            retries=1,
        )
        token = json.loads(token_raw).get("access_token")
        if not token:
            print(f"[WARN] {label}: access_token absent dans la réponse OAuth2.")
            return label, []
    except urllib.error.HTTPError as e:
        print(
            f"[WARN] {label} OAuth2 HTTP {e.code} : vérifiez FRANCE_TRAVAIL_CLIENT_ID / "
            "FRANCE_TRAVAIL_CLIENT_SECRET et l'abonnement à API Offres d'emploi v2."
        )
        return label, []
    except Exception as e:
        print(f"[WARN] {label} OAuth2 : {e}")
        return label, []

    out: list[dict] = []
    seen_ids: set[str] = set()
    auth_headers = {"Authorization": f"Bearer {token}"}

    for mots_cles in ("data engineer", "databricks"):
        params = urllib.parse.urlencode({
            "motsCles": mots_cles,
            "range": "0-99",
            "sort": "1",
        })
        url = f"https://api.francetravail.io/partenaire/offresdemploi/v2/offres/search?{params}"
        try:
            raw_txt = http_request_text(url, method="GET", headers=auth_headers, retries=1)
            if not raw_txt.strip():
                continue
            data = json.loads(raw_txt)
            results = data.get("resultats") if isinstance(data, dict) else []
            for r in (results or []):
                if not isinstance(r, dict):
                    continue
                oid = str(r.get("id") or "").strip()
                if oid and oid in seen_ids:
                    continue
                if oid:
                    seen_ids.add(oid)

                loc_raw = str((r.get("lieuTravail") or {}).get("libelle") or "").strip()
                if loc_raw and "france" not in loc_raw.lower():
                    loc = f"{loc_raw}, France"
                else:
                    loc = loc_raw or "France"

                orig = r.get("origineOffre") or {}
                offer_url = str(orig.get("urlOrigine") or "").strip()
                if not is_valid_url(offer_url) and oid:
                    offer_url = f"https://candidat.francetravail.fr/offres/recherche/detail/{urllib.parse.quote(oid)}"

                sal = str((r.get("salaire") or {}).get("libelle") or "").strip()
                job = make_job(
                    "France Travail (FR)",
                    r.get("intitule"),
                    (r.get("entreprise") or {}).get("nom") or "Entreprise",
                    offer_url,
                    location=loc,
                    date=r.get("dateCreation"),
                    updated_at=r.get("dateActualisation"),
                    description=r.get("description") or "",
                    salary=sal,
                )
                if job:
                    out.append(job)
            time.sleep(0.25)
        except urllib.error.HTTPError as e:
            print(f"[WARN] {label} HTTP {e.code} ({mots_cles})")
            if e.code in (401, 403):
                break
        except Exception as e:
            print(f"[WARN] {label} ({mots_cles}): {e}")

    return label, out


# Requêtes ciblées pour JSearch (rotation économe : 2 requêtes par passage planifié)
JSEARCH_QUERIES: tuple[tuple[str, str, str, bool], ...] = (
    ("data engineer databricks remote", "fr", "France", True),
    ("senior data engineer", "fr", "France", False),
    ("data engineer databricks", "ch", "Switzerland", False),
    ("data engineer", "lu", "Luxembourg", False),
    ("data engineer databricks", "be", "Belgium", False),
    ("data engineer spark remote", "de", "Germany", True),
    ("data engineer databricks", "nl", "Netherlands", False),
    ("data engineer spark remote", "gb", "United Kingdom", True),
)


def _load_jsearch_state(month_key: str) -> dict:
    """Charge le compteur mensuel et l'index de rotation JSearch depuis docs/jsearch_state.json."""
    state = {"monthKey": month_key, "callsThisMonth": 0, "cursorIdx": 0, "lastRunAt": None}
    if not JSEARCH_STATE_FILE.exists():
        return state
    try:
        loaded = json.loads(JSEARCH_STATE_FILE.read_text(encoding="utf-8"))
        if isinstance(loaded, dict):
            state["cursorIdx"] = int(loaded.get("cursorIdx") or 0)
            state["lastRunAt"] = loaded.get("lastRunAt")
            if loaded.get("monthKey") == month_key:
                state["callsThisMonth"] = int(loaded.get("callsThisMonth") or 0)
def load_cached_jobs_by_prefix(prefix: str, days: int) -> list[dict]:
    """
    Conserve uniquement les offres datées et récentes (<= days) d'un connecteur donné
    déjà présentes dans docs/jobs.json entre deux rotations / fenêtres de quota.
    """
    if not JOBS_FILE.exists():
        return []
    cutoff = datetime.now(timezone.utc) - timedelta(days=days)
    kept: list[dict] = []
    try:
        payload = json.loads(JOBS_FILE.read_text(encoding="utf-8"))
        for j in (payload.get("jobs") or []) if isinstance(payload, dict) else []:
            if not isinstance(j, dict):
                continue
            if not str(j.get("sourceLabel") or "").startswith(prefix):
                continue
            dt_str = j.get("date")
            if not dt_str:
                continue
            try:
                dt = datetime.fromisoformat(str(dt_str).replace("Z", "+00:00"))
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                if dt < cutoff:
                    continue
            except Exception:
                continue
            kept.append(j)
    except Exception as e:
        print(f"[WARN] Impossible de lire le cache {prefix} dans {JOBS_FILE} : {e}")
    return kept


def load_cached_jsearch_jobs() -> list[dict]:
    """Conserve les offres JSearch récentes (<= JSEARCH_CACHE_DAYS) entre deux rotations."""
    return load_cached_jobs_by_prefix("JSearch", days=JSEARCH_CACHE_DAYS)


def fetch_jsearch() -> tuple[str, list[dict]]:
    """
    Connecteur optionnel JSearch / Google for Jobs via RapidAPI
    (agrège Google, LinkedIn, Indeed, Glassdoor, etc.).

    Activation : secret RAPIDAPI_KEY (alias accepté : JSEARCH_API_KEY).
    Protection du plan gratuit BASIC (200 req/mois) :
      - Rotation de JSEARCH_QUERIES_PER_RUN (défaut 2) requêtes par passage.
      - Pause minimale JSEARCH_MIN_INTERVAL_HOURS (défaut 8h) sur les crons automatiques
        (contournée lors d'un test manuel workflow_dispatch).
      - Plafond strict JSEARCH_MONTHLY_BUDGET (défaut 180 req/mois).
    """
    label = "api:jsearch"
    api_key = (os.getenv("RAPIDAPI_KEY") or os.getenv("JSEARCH_API_KEY") or "").strip()
    if not api_key:
        return label, []

    monthly_budget = max(1, env_int("JSEARCH_MONTHLY_BUDGET", 180))
    min_interval_hours = max(0, env_int("JSEARCH_MIN_INTERVAL_HOURS", 8))
    queries_per_run = max(1, env_int("JSEARCH_QUERIES_PER_RUN", 2))
    date_posted = os.getenv("JSEARCH_DATE_POSTED", "week").strip().lower()
    if date_posted not in ("all", "today", "3days", "week", "month"):
        date_posted = "week"

    now_utc = datetime.now(timezone.utc)
    month_key = now_utc.strftime("%Y-%m")
    state = _load_jsearch_state(month_key)
    is_manual = os.getenv("GITHUB_EVENT_NAME", "").strip().lower() == "workflow_dispatch"

    if not is_manual and state.get("lastRunAt") and min_interval_hours > 0:
        try:
            last_dt = datetime.fromisoformat(str(state["lastRunAt"]).replace("Z", "+00:00"))
            if last_dt.tzinfo is None:
                last_dt = last_dt.replace(tzinfo=timezone.utc)
            elapsed_h = (now_utc - last_dt).total_seconds() / 3600.0
            if elapsed_h < min_interval_hours:
                print(
                    f"[INFO] {label}: pause quota ({elapsed_h:.1f}h < {min_interval_hours}h, "
                    f"{state['callsThisMonth']}/{monthly_budget} req ce mois) — cache conservé."
                )
                return label, []
        except Exception:
            pass

    remaining = monthly_budget - state["callsThisMonth"]
    if remaining <= 0:
        print(
            f"[INFO] {label}: budget mensuel atteint "
            f"({state['callsThisMonth']}/{monthly_budget} req en {month_key}) — pause jusqu'au 1er du mois."
        )
        return label, []

    to_run = min(queries_per_run, remaining, len(JSEARCH_QUERIES))
    headers = {
        "x-rapidapi-key": api_key,
        "x-rapidapi-host": "jsearch.p.rapidapi.com",
    }
    out: list[dict] = []
    any_success = False
    cursor = state["cursorIdx"] % len(JSEARCH_QUERIES)

    for _ in range(to_run):
        query, code, cname, remote_only = JSEARCH_QUERIES[cursor]
        next_cursor = (cursor + 1) % len(JSEARCH_QUERIES)

        params = {
            "query": query,
            "page": "1",
            "num_pages": "1",
            "date_posted": date_posted,
            "country": code,
            "exclude_job_publishers": "BeBee,Jooble,JobLeads,Jobgether,Talent.com,Trabajo",
        }
        if remote_only:
            params["work_from_home"] = "true"

        url = f"https://jsearch.p.rapidapi.com/search?{urllib.parse.urlencode(params)}"
        try:
            raw_txt = http_request_text(url, method="GET", headers=headers, retries=0)
            data = json.loads(raw_txt)
            any_success = True
            state["callsThisMonth"] += 1
            cursor = next_cursor
            state["cursorIdx"] = cursor

            items = data.get("data") if isinstance(data, dict) else []
            for r in (items or []):
                if not isinstance(r, dict):
                    continue

                apply_url = r.get("job_apply_link") or r.get("job_google_link") or ""
                apply_opts = r.get("apply_options")
                if isinstance(apply_opts, list):
                    direct_opt = next(
                        (
                            opt.get("apply_link")
                            for opt in apply_opts
                            if isinstance(opt, dict) and opt.get("is_direct") and is_valid_url(opt.get("apply_link"))
                        ),
                        None,
                    )
                    if direct_opt:
                        apply_url = direct_opt
                    elif not is_valid_url(apply_url):
                        fallback_opt = next(
                            (
                                opt.get("apply_link")
                                for opt in apply_opts
                                if isinstance(opt, dict) and is_valid_url(opt.get("apply_link"))
                            ),
                            None,
                        )
                        if fallback_opt:
                            apply_url = fallback_opt

                sal = ""
                s_min = r.get("job_min_salary")
                s_max = r.get("job_max_salary")
                if isinstance(s_min, (int, float)) or isinstance(s_max, (int, float)):
                    v_min = int(s_min) if isinstance(s_min, (int, float)) and s_min > 0 else 0
                    v_max = int(s_max) if isinstance(s_max, (int, float)) and s_max > 0 else v_min
                    cur = str(r.get("job_salary_currency") or "EUR").upper()
                    per = str(r.get("job_salary_period") or "YEAR").upper()
                    if v_max > 0:
                        rng = f"{v_min:,}-{v_max:,}" if v_min and v_min != v_max else f"{v_max:,}"
                        suffix = {"MONTH": "/month", "HOUR": "/hour", "WEEK": "/week", "DAY": "/day"}.get(per, "")
                        sal = f"{rng} {cur}{suffix}"
                elif r.get("job_salary"):
                    sal = str(r.get("job_salary")).strip()

                raw_loc = str(r.get("job_location") or "").strip()
                if not raw_loc:
                    parts = [str(r.get(k) or "").strip() for k in ("job_city", "job_state")]
                    raw_loc = ", ".join(p for p in parts if p)
                loc = raw_loc if (raw_loc and cname.lower() in raw_loc.lower()) else (f"{raw_loc}, {cname}" if raw_loc else cname)
                is_remote = bool(r.get("job_is_remote"))
                if is_remote and "remote" not in loc.lower():
                    loc = f"Remote ({loc})"

                desc_parts = [str(r.get("job_description") or "").strip()]
                highlights = r.get("job_highlights")
                if isinstance(highlights, dict) and len(desc_parts[0]) < 400:
                    for sec in ("Qualifications", "Responsibilities", "Benefits"):
                        sec_items = highlights.get(sec)
                        if isinstance(sec_items, list) and sec_items:
                            desc_parts.append(f"\n{sec}:\n" + "\n".join(f"- {x}" for x in sec_items if x))
                description = "\n".join(p for p in desc_parts if p)

                pub_clean = re.sub(r"\s+", " ", str(r.get("job_publisher") or "")).strip()[:22]
                src_label = f"JSearch · {pub_clean} ({code.upper()})" if pub_clean else f"JSearch ({code.upper()})"

                job = make_job(
                    src_label,
                    r.get("job_title"),
                    r.get("employer_name") or "Entreprise",
                    apply_url,
                    location=loc,
                    date=r.get("job_posted_at_datetime_utc") or r.get("job_posted_at_timestamp"),
                    description=description,
                    salary=sal,
                    explicit_wm="remote" if is_remote else "",
                )
                if job:
                    out.append(job)

            time.sleep(0.35)
        except urllib.error.HTTPError as e:
            if e.code in (401, 403):
                print(
                    f"[WARN] {label} HTTP {e.code} : vérifiez RAPIDAPI_KEY et votre abonnement "
                    "au plan BASIC gratuit de JSearch sur RapidAPI."
                )
                break
            if e.code == 429:
                print(f"[WARN] {label} HTTP 429 : quota RapidAPI atteint — arrêt des appels JSearch sur ce run.")
                break
            print(f"[WARN] {label} HTTP {e.code} ({code}/{query})")
            break
        except Exception as e:
            print(f"[WARN] {label} ({code}/{query}): {e}")
            break

    if any_success:
        state["lastRunAt"] = now_utc.isoformat()
        try:
            JSEARCH_STATE_FILE.write_text(json.dumps(state, indent=2), encoding="utf-8")
        except Exception as e:
            print(f"[WARN] Impossible d'écrire {JSEARCH_STATE_FILE} : {e}")
        print(
            f"[INFO] {label}: {state['callsThisMonth']}/{monthly_budget} req utilisées ce mois "
            f"({month_key}), {len(out)} offre(s) retenue(s), prochain index={state['cursorIdx']}"
        )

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
            raw_jobs = data.get("jobs") if isinstance(data, dict) else []
            for r in (raw_jobs or []):
                if not isinstance(r, dict):
                    continue
                job = make_job(
                    "Jobicy",
                    r.get("jobTitle"),
                    r.get("companyName"),
                    r.get("url"),
                    location=r.get("jobGeo") or "Remote",
                    date=r.get("pubDate"),
                    description=r.get("jobExcerpt") or "",
                    salary=format_salary_range(
                        r.get("annualSalaryMin"),
                        r.get("annualSalaryMax"),
                        str(r.get("salaryCurrency") or ""),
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
        raw_jobs = (
            (data.get("jobs") or data.get("data"))
            if isinstance(data, dict)
            else (data if isinstance(data, list) else [])
        )
        for r in (raw_jobs or []):
            if not isinstance(r, dict):
                continue
            countries = [str(c) for c in (r.get("countries") or []) if c]
            loc = f"Remote ({', '.join(countries)})" if countries else "Remote Worldwide"
            sal = str(r.get("paySummary") or "").strip() or format_salary_range(
                r.get("payMin"),
                r.get("payMax"),
                str(r.get("payCurrency") or "USD"),
            )
            skills = [str(s) for s in (r.get("skills") or []) if s]
            job = make_job(
                "OpenTrain AI",
                r.get("title"),
                r.get("companyName") or "OpenTrain AI",
                r.get("applyUrl") or r.get("url"),
                location=loc,
                date=r.get("datePosted") or r.get("updatedAt"),
                description=f"{r.get('summary') or ''} {r.get('descriptionText') or ''} {' '.join(skills)}",
                salary=sal,
                explicit_wm="remote",
            )
            if job:
                out.append(job)
    except Exception as e:
        print(f"[WARN] {label}: {e}")
    return label, out


def fetch_4dayweek() -> tuple[str, list[dict]]:
    """Interroge l'API REST publique v2 de 4dayweek.io (sans authentification, salaires en centimes)."""
    label = "api:4dayweek"
    urls = (
        "https://4dayweek.io/api/v2/jobs?q=data%20engineer&work_arrangement=remote&limit=100&page=1",
        "https://4dayweek.io/api/v2/jobs?q=databricks&limit=50&page=1",
    )
    out: list[dict] = []
    for url in urls:
        try:
            data = http_get_json(url)
            items = data.get("data") if isinstance(data, dict) else []
            for r in (items or []):
                if not isinstance(r, dict):
                    continue
                sal_min = r.get("salary_min")
                sal_max = r.get("salary_max")
                sal_cur = str(r.get("salary_currency") or "USD").upper()
                sal_period = str(r.get("salary_period") or "year").lower()
                sal = ""
                if isinstance(sal_min, (int, float)) or isinstance(sal_max, (int, float)):
                    v_min = int(sal_min / 100) if isinstance(sal_min, (int, float)) and sal_min > 0 else 0
                    v_max = int(sal_max / 100) if isinstance(sal_max, (int, float)) and sal_max > 0 else v_min
                    if v_max > 0:
                        rng = f"{v_min:,}-{v_max:,}" if v_min and v_min != v_max else f"{v_max:,}"
                        suffix = f"/{sal_period}" if sal_period and sal_period != "year" else ""
                        sal = f"{rng} {sal_cur}{suffix}"

                locs = [
                    str(loc.get("country") or "").strip()
                    for loc in (r.get("locations") or [])
                    if isinstance(loc, dict) and loc.get("country")
                ]
                wm = str(r.get("work_arrangement") or "").lower()
                if wm == "remote":
                    loc_str = f"Remote ({', '.join(dict.fromkeys(locs))})" if locs else "Remote Worldwide"
                else:
                    loc_str = ", ".join(dict.fromkeys(locs)) or "Europe"

                extras = [
                    str(x.get("name") or "")
                    for bucket in ("stack", "tools", "skills")
                    for x in (r.get(bucket) or [])
                    if isinstance(x, dict) and x.get("name")
                ]
                sched = str(r.get("schedule_type") or "").replace("_", " ").strip()
                sched_note = f"\n[Rythme : {sched}]" if sched else ""
                job_url = r.get("url") or (f"https://4dayweek.io/job/{r['slug']}" if r.get("slug") else "")
                job = make_job(
                    "4dayweek.io",
                    r.get("title"),
                    (r.get("company") or {}).get("name") or "Entreprise",
                    job_url,
                    location=loc_str,
                    date=r.get("posted_at"),
                    description=f"{r.get('description') or ''}{sched_note} {' '.join(extras)}",
                    salary=sal,
                    explicit_wm=wm if wm in ("remote", "hybrid", "onsite") else "",
                )
                if job:
                    out.append(job)
            time.sleep(0.2)
        except urllib.error.HTTPError as e:
            print(f"[WARN] {label} HTTP {e.code} ({url})")
            if e.code == 429:
                break
        except Exception as e:
            print(f"[WARN] {label}: {e}")
    return label, out


def fetch_remotejobs_org() -> tuple[str, list[dict]]:
    """Interroge l'API publique v1 de RemoteJobs.org (sans clé, 200 req/h)."""
    label = "api:remotejobs-org"
    urls = (
        "https://remotejobs.org/api/v1/jobs?q=data%20engineer&workArrangement=remote&limit=50&offset=0",
        "https://remotejobs.org/api/v1/jobs?q=databricks&limit=50&offset=0",
        "https://remotejobs.org/api/v1/jobs?category=data-science&workArrangement=remote&limit=50&offset=0",
    )
    out: list[dict] = []
    for url in urls:
        try:
            data = http_get_json(url)
            items = data.get("data") if isinstance(data, dict) else []
            for r in (items or []):
                if not isinstance(r, dict):
                    continue
                sal = str(r.get("salary_text") or "").strip()
                if not sal and (r.get("salary_min") or r.get("salary_max")):
                    s_min = int(r["salary_min"]) if isinstance(r.get("salary_min"), (int, float)) else 0
                    s_max = int(r["salary_max"]) if isinstance(r.get("salary_max"), (int, float)) else s_min
                    cur = str(r.get("salary_currency") or "USD").upper()
                    per = str(r.get("salary_period") or "year").lower()
                    if s_max > 0:
                        rng = f"{s_min:,}-{s_max:,}" if s_min and s_min != s_max else f"{s_max:,}"
                        suffix = f"/{per}" if per and per != "year" else ""
                        sal = f"{rng} {cur}{suffix}"

                norm = r.get("location_normalization") if isinstance(r.get("location_normalization"), dict) else {}
                wm = str(norm.get("work_arrangement") or "remote").lower()
                job = make_job(
                    "RemoteJobs.org",
                    r.get("title"),
                    (r.get("company") or {}).get("name") or "Entreprise",
                    r.get("apply_url") or r.get("url"),
                    location=r.get("location") or "Remote",
                    date=r.get("posted_at"),
                    description=r.get("description") or "",
                    salary=sal,
                    explicit_wm=wm if wm in ("remote", "hybrid", "onsite") else "remote",
                )
                if job:
                    out.append(job)
            time.sleep(0.25)
        except urllib.error.HTTPError as e:
            print(f"[WARN] {label} HTTP {e.code} ({url})")
            if e.code == 429:
                break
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
    """Assemble le message d'alerte sans couper d'URL et signale s'il est tronqué."""
    header = f"DataJob Live — {len(candidates)} nouvelle(s) offre(s) cible(s) :"
    lines = [header]
    total_len = len(header)
    shown = 0

    for score, j in candidates[:MAX_ALERTS_PER_RUN]:
        sal = f" | {j['salary']}" if j.get("salary") else ""
        block = (
            f"\n\n• [{score}%] {j['title']} — {j['company']}"
            f"\n  {j['location']}{sal} ({j['sourceLabel']})"
            f"\n  {j['url']}"
        )
        if total_len + len(block) > (max_chars - 70):
            break
        lines.append(block)
        total_len += len(block)
        shown += 1

    remaining = len(candidates) - shown
    if remaining > 0:
        lines.append(f"\n\n… (+{remaining} autre(s) offre(s) à consulter dans DataJob Live)")

    return "".join(lines)


def send_telegram(token: str, chat_id: str, text: str) -> None:
    payload = urllib.parse.urlencode(
        {"chat_id": chat_id, "text": text, "disable_web_page_preview": "true"}
    ).encode("utf-8")
    http_request_text(
        f"https://api.telegram.org/bot{token}/sendMessage",
        method="POST",
        data=payload,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        retries=1,
    )


def send_discord(webhook_url: str, text: str) -> None:
    data = json.dumps({"content": text}).encode("utf-8")
    http_request_text(
        webhook_url,
        method="POST",
        data=data,
        headers={"Content-Type": "application/json"},
        retries=1,
    )


def notify_new_matches(jobs: list[dict], prev_seen_list: list[str], first_run: bool) -> list[str]:
    """
    Identifie les nouvelles offres récentes, envoie les alertes et conserve l'ordre FIFO.
    En cas d'échec réseau total des canaux d'alerte configurés, les URLs candidates ne sont
    pas marquées comme vues afin d'être retentées au run suivant.
    """
    seen_set = set(prev_seen_list)
    updated_list = list(prev_seen_list)
    candidates: list[tuple[int, dict]] = []
    candidate_urls: list[str] = []
    cutoff_dt = datetime.now(timezone.utc) - timedelta(days=ALERT_MAX_AGE_DAYS)

    for j in jobs:
        nu = normalize_url(j["url"])
        if nu in seen_set:
            continue

        if first_run:
            seen_set.add(nu)
            updated_list.append(nu)
            continue

        is_too_old = False
        if j.get("date"):
            try:
                dt = datetime.fromisoformat(str(j["date"]).replace("Z", "+00:00"))
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                if dt < cutoff_dt:
                    is_too_old = True
            except Exception:
                pass

        if is_too_old:
            seen_set.add(nu)
            updated_list.append(nu)
            continue

        score, is_target_geo_mode, is_restricted = quick_score(j)
        if score < MIN_ALERT_SCORE or not is_target_geo_mode or (not ALERT_ALLOW_RESTRICTED and is_restricted):
            seen_set.add(nu)
            updated_list.append(nu)
            continue

        candidates.append((score, j))
        candidate_urls.append(nu)

    mark_candidates_seen = True
    if candidates:
        candidates.sort(key=lambda x: x[0], reverse=True)
        tg_token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
        tg_chat = os.getenv("TELEGRAM_CHAT_ID", "").strip()
        discord_url = os.getenv("DISCORD_WEBHOOK_URL", "").strip()

        has_tg = bool(tg_token and tg_chat)
        has_discord = bool(discord_url)
        any_delivered = False

        if has_tg:
            try:
                send_telegram(tg_token, tg_chat, build_alert_message(candidates, 3950))
                any_delivered = True
                print(f"[INFO] Alerte Telegram envoyée ({len(candidates)} offre(s)).")
            except Exception as e:
                print(f"[WARN] Échec envoi Telegram : {e}")

        if has_discord:
            try:
                send_discord(discord_url, build_alert_message(candidates, 1950))
                any_delivered = True
                print(f"[INFO] Alerte Discord envoyée ({len(candidates)} offre(s)).")
            except Exception as e:
                print(f"[WARN] Échec envoi Discord : {e}")

        if (has_tg or has_discord) and not any_delivered:
            mark_candidates_seen = False
            print(f"[WARN] {len(candidate_urls)} offre(s) non marquée(s) comme lue(s) pour retry au prochain run.")
    else:
        print(f"[INFO] Aucune nouvelle alerte envoyée (first_run={first_run}).")

    if mark_candidates_seen:
        for nu in candidate_urls:
            if nu not in seen_set:
                seen_set.add(nu)
                updated_list.append(nu)

    return updated_list[-MAX_SEEN_URLS:]


# =============================================================================
# 6. DÉDUPLICATION & EXÉCUTION PRINCIPALE
# =============================================================================
ATS_SOURCE_LABELS = {"Greenhouse", "Lever", "Ashby", "SmartRecruiters", "Recruitee", "Workable"}


def _job_richness(job: dict) -> tuple[int, int, int, int]:
    """Score de qualité pour garder la meilleure copie en cas de doublon multi-sources."""
    return (
        1 if job.get("sourceLabel") in ATS_SOURCE_LABELS else 0,
        1 if job.get("salary") else 0,
        len(job.get("description") or ""),
        1 if job.get("date") else 0,
    )


def _job_keys(job: dict) -> tuple[str, str]:
    """Calcule les deux clés de déduplication (URL normalisée + entreprise/titre/lieu)."""
    nu = normalize_url(job["url"])
    loc_key = re.sub(r"[^a-z0-9]+", " ", job.get("location", "").lower()).strip()[:40]
    pk = f"{job['company'].lower()}::{job['title'].lower()}::{loc_key}"
    return nu, pk


def dedupe_jobs(raw_jobs: list[dict]) -> list[dict]:
    """Déduplique sans laisser de clé orpheline tout en gardant la fiche la plus riche."""
    by_url: dict[str, dict] = {}
    by_pair: dict[str, dict] = {}

    for j in raw_jobs:
        nu, pk = _job_keys(j)
        conflicts: dict[int, dict] = {}
        if nu in by_url:
            conflicts[id(by_url[nu])] = by_url[nu]
        if pk in by_pair:
            conflicts[id(by_pair[pk])] = by_pair[pk]

        if not conflicts:
            by_url[nu] = j
            by_pair[pk] = j
            continue

        # En cas d'égalité de richesse, conserve la première occurrence (offre fraîche prioritaire sur le cache)
        best = max([*conflicts.values(), j], key=_job_richness)
        if best is j:
            for old in conflicts.values():
                old_nu, old_pk = _job_keys(old)
                if by_url.get(old_nu) is old:
                    by_url.pop(old_nu, None)
                if by_pair.get(old_pk) is old:
                    by_pair.pop(old_pk, None)
            by_url[nu] = j
            by_pair[pk] = j

    deduped = list({id(v): v for v in by_url.values()}.values())
    deduped.sort(key=lambda x: x.get("date") or "", reverse=True)
    return deduped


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
        fetch_himalayas,
        fetch_remoteok,
        fetch_workingnomads,
        fetch_jobicy,
        fetch_opentrain,
        fetch_4dayweek,
        fetch_remotejobs_org,
        fetch_nofluffjobs,
        fetch_justjoin,
        fetch_wwr_rss,
        fetch_berlinstartupjobs_rss,
        fetch_hackernews_hiring,
        fetch_adzuna_europe,
        fetch_france_travail,
        fetch_jsearch,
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
        lambda: fetch_techjobs_light(
            "https://devitjobs.fr/api/jobsLight",
            "https://devitjobs.fr",
            "DevITjobs (FR)",
            "France",
            "€",
        ),
        lambda: fetch_techjobs_light(
            "https://devitjobs.nl/api/jobsLight",
            "https://devitjobs.nl",
            "DevITjobs (NL)",
            "Netherlands",
            "€",
        ),
        lambda: fetch_techjobs_light(
            "https://devitjobs.uk/api/jobsLight",
            "https://devitjobs.uk",
            "DevITjobs (UK)",
            "United Kingdom",
            "£",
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

    if (os.getenv("RAPIDAPI_KEY") or os.getenv("JSEARCH_API_KEY") or "").strip():
        cached_jsearch = load_cached_jsearch_jobs()
        if cached_jsearch:
            raw_jobs.extend(cached_jsearch)
            print(f"[INFO] Cache JSearch réinjecté : {len(cached_jsearch)} offre(s) <= {JSEARCH_CACHE_DAYS}j")

    deduped = dedupe_jobs(raw_jobs)

    # Garde-fou anti-écrasement en cas de panne réseau globale
    if not deduped and JOBS_FILE.exists():
        try:
            prev_count = int(json.loads(JOBS_FILE.read_text(encoding="utf-8")).get("count") or 0)
        except Exception:
            prev_count = 0
        if prev_count > 0:
            print(f"[ERROR] 0 offre récupérée alors que {JOBS_FILE} en contenait {prev_count} — fichier précédent conservé.")
            raise SystemExit(1)

    payload = {
        "generatedAt": datetime.now(timezone.utc).isoformat(),
        "count": len(deduped),
        "jobs": deduped,
    }
    JOBS_FILE.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")

    prev_seen_list, first_run = load_seen_urls()
    updated_seen_list = notify_new_matches(deduped, prev_seen_list, first_run)
    SEEN_FILE.write_text(json.dumps(updated_seen_list), encoding="utf-8")

    print(
        f"OK — {len(deduped)} offres propres écrites dans {JOBS_FILE} "
        f"({active_sources}/{len(tasks)} sources actives, {len(raw_jobs)} avant dédup, first_run={first_run})"
    )


if __name__ == "__main__":
    main()
