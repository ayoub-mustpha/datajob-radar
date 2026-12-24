#!/usr/bin/env python3
"""
DataJob Live — Collecteur backend sans CORS (100 % bibliothèque standard Python 3.11+).

Ce script :
1. Interroge en parallèle les ATS (Greenhouse US/EU, Lever US/EU, Ashby, SmartRecruiters,
   Recruitee, Workable) et les APIs Remote / Europe (Remotive, Arbeitnow, Himalayas,
   RemoteOK, WorkingNomads, Jobicy, OpenTrain AI, 4dayweek.io, RemoteJobs.org,
   NoFluffJobs EU, JustJoin.it, We Work Remotely RSS, BerlinStartupJobs RSS,
   SwissDevJobs, GermanTechJobs, DevITjobs FR/NL/UK, Hacker News « Who is hiring? »,
   + connecteurs optionnels France Travail & Adzuna Europe).
2. Nettoie le HTML (y compris double-encodage Greenhouse) et filtre strictement
   les offres Data Engineering / Analytics / Platform dans docs/jobs.json.
3. Conserve la fiche la plus riche lors de la déduplication, mémorise l'historique FIFO
   dans docs/seen_urls.json et alerte sur Telegram / Discord pour les opportunités
   Full Remote (Europe/Monde) ou Hybrides (FR / CH / LU / BE / Europe).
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

USER_AGENT = "DataJobRadar/1.5 (+https://github.com/datajob-radar)"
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
        "docplanner", "paddle", "masabi", "nevis", "Infinite Lambda",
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
    r"t[eé]l[eé]travail\s+hybride|travail\s+hybride|"
    r"(?:1|2|3|4|one|two|three|four)(?:\s*[-–to/à]\s*(?:2|3|4|four))?\s*"
    r"(?:days?|x|jours?|j)\s*(?:a|per|par|/)?\s*(?:week|semaine)?\s*"
    r"(?:in|at|on|au|sur|de)\s*(?:the\s+|our\s+)?(?:office|bureau|site|t[eé]l[eé]travail)|"
    r"(?:1|2|3|4)(?:\s*[-–à]\s*(?:2|3|4))?\s*(?:jours?|j)\s+(?:de\s+)?(?:t[eé]l[eé]travail|sur\s+site|au\s+bureau))\b",
    re.I,
)
NEGOTIABLE_RE = re.compile(
    r"\b(remote[- ]?friendly|flexible\s+working|work\s+from\s+home\s+optional|"
    r"t[eé]l[eé]travail\s+(?:possible|occasionnel|flexible|partiel)|"
    r"remote\s+possible|remote\s+negotiable|[aà]\s+n[eé]gocier)\b",
    re.I,
)
FULL_REMOTE_RE = re.compile(
    r"\b(full[- ]?remote|100\s*%\s*(?:remote|t[eé]l[eé]travail)|fully\s+remote|"
    r"t[eé]l[eé]travail\s+total|remote[- ]?first|remote\s+(?:only|anywhere|worldwide|"
    r"europe|eu|emea|france|uk|germany|spain|global))\b",
    re.I,
)
US_ONLY_RE = re.compile(
    r"\b(us[\s-]*only|united\s+states\s+only|usa\s+only|san\s+francisco|new\s+york|"
    r"austin|seattle|boston|chicago|california|texas|north\s+america\s+only|"
    r"americas\s+only|canada\s+only|united\s+states)\b",
    re.I,
)
EU_OK_RE = re.compile(
    r"\b(europe|emea|\beu\b|worldwide|anywhere|global|"
    r"france|paris(?!\s*,?\s*(?:tx|texas))|lyon|marseille|toulouse|nantes|lille|bordeaux|nice|strasbourg|rennes|montpellier|la\s+d[eé]fense|[iî]le[- ]de[- ]france|"
    r"switzerland|suisse|schweiz|zurich|z[uü]rich|geneva|gen[eè]ve|lausanne|basel|b[aâ]le|bern|berne|zug|"
    r"luxembourg|kirchberg|esch-sur-alzette|"
    r"belgium|belgique|belgi[eë]|brussels|bruxelles|antwerp|anvers|ghent|gand|li[eè]ge|leuven|flanders|"
    r"germany|deutschland|berlin|munich|m[uü]nchen|frankfurt|hamburg|"
    r"netherlands|holland|amsterdam|rotterdam|utrecht|eindhoven|"
    r"united\s+kingdom|\buk\b|london|manchester|edinburgh|ireland|dublin|"
    r"spain|espana|madrid|barcelona|portugal|lisbon|porto|"
    r"italy|milan|milano|rome|austria|vienna|wien|"
    r"poland|warsaw|krakow|wroclaw|gdansk|"
    r"sweden|stockholm|denmark|copenhagen|norway|oslo|finland|helsinki|"
    r"czech|prague|romania|bucharest|hungary|budapest|estonia|tallinn|lithuania|vilnius|greece|athens)\b",
    re.I,
)
TARGET_HYBRID_HUB_RE = re.compile(
    r"\b(france|paris(?!\s*,?\s*(?:tx|texas))|lyon|marseille|toulouse|nantes|lille|bordeaux|nice|strasbourg|rennes|montpellier|la\s+d[eé]fense|[iî]le[- ]de[- ]france|"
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
    raise last_err or RuntimeError(f"Échec HTTP sur {url}")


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
    # 1. Décodage des entités AVANT suppression des balises (jusqu'à stabilité)
    for _ in range(3):
        unescaped = html.unescape(s)
        if unescaped == s:
            break
        s = unescaped
    # 2. Retire commentaires et blocs script/style complets
    s = re.sub(r"<!--.*?-->", " ", s, flags=re.S)
    s = re.sub(r"<(script|style)\b[^>]*>.*?</\1>", " ", s, flags=re.I | re.S)
    # 3. Convertit la structure de bloc en retours à la ligne lisibles (évite <link>)
    s = re.sub(r"<br\s*/?>|</(?:p|div|li|h[1-6]|tr)>", "\n", s, flags=re.I)
    s = re.sub(r"<li\b[^>]*>", "- ", s, flags=re.I)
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
    """Convertit un timestamp (s/ms ou chaîne numérique), ISO ou RFC 2822 en ISO-8601 UTC."""
    if val is None or val == "" or isinstance(val, bool):
        return None
    now_limit = datetime.now(timezone.utc) + timedelta(days=2)

    def _finalize(dt: datetime) -> str | None:
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        dt_utc = dt.astimezone(timezone.utc)
        # Rejette les dates aberrantes trop anciennes (< 2018) ou dans le futur lointain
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
        return not EXCLUDE_TITLE_RE.search(title)
    if company.strip().lower() == "databricks":
        return bool(re.search(r"\bdatabricks\s+(?:sql|workflows?|clusters?|dlt|delta|unity|asset\s+bundles?|connect|photon|runtime)\b", desc, re.I))
    return bool(DATABRICKS_TECH_RE.search(desc))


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
            r"\b(100\s*%\s*(?:remote|t[eé]l[eé]travail)|full[- ]?remote|fully\s+remote|remote[- ]?first)\b",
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
    is_target_geo_mode = True si Full Remote (Europe/Monde) OU Hybride en Europe
    (France, Suisse, Luxembourg, Belgique et reste de l'Europe) quand activé.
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

    is_us_only = bool(US_ONLY_RE.search(loc_title) and not EU_OK_RE.search(loc_title))
    is_europe_loc = bool(EU_OK_RE.search(loc_title)) and not is_us_only
    is_remote_eu = (wm == "full_remote") and not is_us_only
    is_hybrid_eu = (wm in ("hybrid", "negotiable")) and is_europe_loc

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

    # 1. Exclut TOUJOURS en premier les postes non-engineering (ex: "Data Platform Sales Engineer")
    if EXCLUDE_TITLE_RE.search(clean_title):
        return None

    clean_company = str(company or "Entreprise").strip()
    clean_desc = strip_html(str(description or ""))

    # 2. Match fort sur l'intitulé OU intitulé Data général OU vraie stack Data en description
    is_strong_title = bool(STRONG_DATA_TITLE_RE.search(clean_title))
    if not is_strong_title:
        is_general_title = bool(GENERAL_DATA_TITLE_RE.search(clean_title))
        has_real_stack = bool(DATA_STACK_DESC_RE.search(clean_desc)) or has_databricks_tech(
            clean_title, clean_desc, clean_company
        )
        if not (is_general_title or has_real_stack):
            return None

    # Ne force jamais "Remote" par défaut si la localisation est absente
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
        details_fetched = 0
        for r in data.get("jobs", []):
            title = str(r.get("title") or "")
            loc = ", ".join(x for x in (r.get("city"), r.get("country")) if x)
            if r.get("telecommuting"):
                loc = f"Remote ({loc})" if loc else "Remote"
            desc = f"{title} {r.get('department', '')} {r.get('employment_type', '')}"
            explicit_wm = "remote" if r.get("telecommuting") else ""

            # Enrichit les fiches Data Engineer avec la description complète (plafonné)
            shortcode = str(r.get("shortcode") or "").strip()
            if (
                shortcode
                and STRONG_DATA_TITLE_RE.search(title)
                and not EXCLUDE_TITLE_RE.search(title)
                and details_fetched < MAX_WORKABLE_DETAILS_PER_COMPANY
            ):
                details_fetched += 1
                try:
                    det = http_get_json(
                        f"https://apply.workable.com/api/v3/accounts/{urllib.parse.quote(slug)}/jobs/{urllib.parse.quote(shortcode)}"
                    )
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
            sal = (
                f"{cur} {r.get('annualSalaryFrom', '')}-{r.get('annualSalaryTo', '')}".strip()
                if (r.get("annualSalaryFrom") or r.get("annualSalaryTo"))
                else ""
            )
            techs = [str(t) for t in (r.get("technologies") or []) if t]
            # Décode la vraie date de création depuis l'ObjectId MongoDB (évite les faux bumps activeFrom)
            real_created = decode_mongo_objectid_date(r.get("_id")) or r.get("activeFrom")
            job = make_job(
                source_label,
                r.get("name"),
                r.get("company"),
                full_url,
                location=f"{r.get('city') or country}, {country}",
                date=real_created,
                updated_at=r.get("activeFrom"),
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
                # Lit la restriction géographique réelle (<region> = "USA Only", "Europe Only", "Anywhere in the World")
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
            # Format fréquent : "Senior Data Engineer // Company Name"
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
            )
            postings = data.get("postings") if isinstance(data, dict) else []
            for r in (postings or [])[:120]:
                if not isinstance(r, dict):
                    continue
                slug = str(r.get("url") or "").strip()
                if not slug:
                    continue
                job_url = slug if slug.startswith("http") else f"https://nofluffjobs.com/job/{slug.lstrip('/')}"
                sal_obj = r.get("salary") or {}
                sal = ""
                if isinstance(sal_obj, dict) and (sal_obj.get("from") or sal_obj.get("to")):
                    s_cur = str(sal_obj.get("currency") or "EUR").upper()
                    s_type = str(sal_obj.get("type") or "").strip()
                    sal = f"{sal_obj.get('from', '')}-{sal_obj.get('to', '')} {s_cur}{f' ({s_type})' if s_type else ''}".strip()

                loc_obj = r.get("location") or {}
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
                tiles = [
                    str(v.get("value") or "")
                    for v in ((r.get("tiles") or {}).get("values") or [])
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
                    description=f"{r.get('title', '')} {' '.join(tiles)}",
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
    """API publique JustJoin.it (offres tech & Data Europe Remote / Hybride avec salaires)."""
    label = "api:justjoin"
    out: list[dict] = []
    wm_map = {"remote": "remote", "partly_remote": "hybrid", "office": "onsite"}
    try:
        data = http_get_json("https://justjoin.it/api/offers")
        items = data if isinstance(data, list) else []
        for r in items:
            if not isinstance(r, dict):
                continue
            oid = str(r.get("id") or r.get("slug") or "").strip()
            if not oid:
                continue
            title = str(r.get("title") or "")
            cat = str(r.get("marker_icon") or "").lower()
            skills = [
                str(s.get("name") or "") if isinstance(s, dict) else str(s)
                for s in (r.get("skills") or r.get("requiredSkills") or [])
            ]
            # Pré-filtre rapide avant make_job pour traiter efficacement les ~10k offres
            if cat not in ("data", "python", "scala", "analytics") and not (
                STRONG_DATA_TITLE_RE.search(title) or GENERAL_DATA_TITLE_RE.search(title)
            ):
                continue

            sal = ""
            for emp in (r.get("employment_types") or []):
                if isinstance(emp, dict) and isinstance(emp.get("salary"), dict):
                    s = emp["salary"]
                    if s.get("from") or s.get("to"):
                        sal = f"{s.get('from', '')}-{s.get('to', '')} {str(s.get('currency') or 'EUR').upper()}/month"
                        break

            wp = str(r.get("workplace_type") or r.get("workplaceType") or "").lower()
            city = str(r.get("city") or "").strip()
            country = str(r.get("country_code") or "EU").upper()
            loc_str = (
                f"Remote ({city or country}, Europe)"
                if wp == "remote"
                else ", ".join(x for x in (city, country) if x)
            )
            job = make_job(
                "JustJoin.it (EU)",
                title,
                r.get("company_name") or r.get("companyName"),
                f"https://justjoin.it/job-offer/{urllib.parse.quote(oid)}",
                location=loc_str,
                date=r.get("published_at") or r.get("publishedAt"),
                description=f"{title} {' '.join(skills)}",
                salary=sal,
                explicit_wm=wm_map.get(wp, ""),
            )
            if job:
                out.append(job)
    except Exception as e:
        print(f"[WARN] {label}: {e}")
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
        for hit in (stories.get("hits") or []):
            if "who is hiring" in str(hit.get("title") or "").lower():
                story_id = hit.get("objectID")
                break
        if not story_id:
            return label, []

        comments = http_get_json(
            f"https://hn.algolia.com/api/v1/search_by_date"
            f"?tags=comment,story_{urllib.parse.quote(str(story_id))}&hitsPerPage=200"
        )
        for c in (comments.get("hits") or []):
            # Ne garde que les commentaires racine (une annonce = un parent == story)
            if str(c.get("parent_id")) != str(story_id):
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

            # Ne garde que les annonces Europe / Remote pertinentes Data
            if not (EU_OK_RE.search(clean) or re.search(r"\bremote\b", first_line, re.I)):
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


def fetch_adzuna_europe() -> tuple[str, list[dict]]:
    """
    Connecteur optionnel Adzuna Europe (gratuit avec secrets ADZUNA_APP_ID & ADZUNA_APP_KEY).
    Couvre : France (fr), Suisse (ch), Belgique (be), Pays-Bas (nl), Allemagne (de),
    Royaume-Uni (gb), Autriche (at), Italie (it), Espagne (es), Pologne (pl).
    """
    label = "api:adzuna-eu"
    app_id = os.getenv("ADZUNA_APP_ID", "").strip()
    app_key = os.getenv("ADZUNA_APP_KEY", "").strip()
    if not app_id or not app_key:
        return label, []

    countries = (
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
    out: list[dict] = []
    for code, cname, cur in countries:
        for query in ("data engineer", "databricks"):
            url = (
                f"https://api.adzuna.com/v1/api/jobs/{code}/search/1"
                f"?app_id={urllib.parse.quote(app_id)}&app_key={urllib.parse.quote(app_key)}"
                f"&results_per_page=40&what={urllib.parse.quote(query)}&sort_by=date"
            )
            try:
                data = http_get_json(url)
                for r in (data.get("results") or []):
                    sal = ""
                    if r.get("salary_min") or r.get("salary_max"):
                        s_min = int(r["salary_min"]) if r.get("salary_min") else 0
                        s_max = int(r["salary_max"]) if r.get("salary_max") else s_min
                        sal = f"{s_min:,}-{s_max:,} {cur}" if s_min and s_min != s_max else f"{s_max:,} {cur}"
                    loc_disp = (r.get("location") or {}).get("display_name") or cname
                    job = make_job(
                        f"Adzuna ({code.upper()})",
                        r.get("title"),
                        (r.get("company") or {}).get("display_name") or "Entreprise",
                        r.get("redirect_url"),
                        location=f"{loc_disp}, {cname}" if cname.lower() not in loc_disp.lower() else loc_disp,
                        date=r.get("created"),
                        description=r.get("description") or "",
                        salary=sal,
                    )
                    if job:
                        out.append(job)
                time.sleep(0.2)
            except Exception as e:
                print(f"[WARN] {label} ({code}/{query}): {e}")
    return label, out


def fetch_france_travail() -> tuple[str, list[dict]]:
    """
    Connecteur optionnel API officielle France Travail v2 (gratuit via OAuth2 :
    secrets FRANCE_TRAVAIL_CLIENT_ID & FRANCE_TRAVAIL_CLIENT_SECRET).
    """
    label = "api:france-travail"
    client_id = os.getenv("FRANCE_TRAVAIL_CLIENT_ID", "").strip()
    client_secret = os.getenv("FRANCE_TRAVAIL_CLIENT_SECRET", "").strip()
    if not client_id or not client_secret:
        return label, []

    out: list[dict] = []
    try:
        token_body = urllib.parse.urlencode({
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": client_secret,
            "scope": "api_offresdemploiv2 o2dsoffre",
        }).encode("utf-8")
        token_raw = http_request_text(
            "https://entreprise.francetravail.fr/connexion/oauth2/access_token?realm=%2Fpartenaire",
            method="POST",
            data=token_body,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
        )
        access_token = (json.loads(token_raw) or {}).get("access_token")
        if not access_token:
            return label, []

        auth_hdr = {"Authorization": f"Bearer {access_token}"}
        for kw in ("data engineer", "databricks", "pyspark"):
            url = (
                "https://api.francetravail.io/partenaire/offresdemploi/v2/offres/search"
                f"?motsCles={urllib.parse.quote(kw)}&range=0-75&sort=1"
            )
            try:
                data = http_get_json(url, headers=auth_hdr)
                for r in (data.get("resultats") or []):
                    loc_lib = (r.get("lieuTravail") or {}).get("libelle") or "France"
                    sal_lib = (r.get("salaire") or {}).get("libelle") or ""
                    orig_url = (r.get("origineOffre") or {}).get("urlOrigine") or f"https://candidat.francetravail.fr/offres/recherche/detail/{r.get('id')}"
                    job = make_job(
                        "France Travail (FR)",
                        r.get("intitule"),
                        (r.get("entreprise") or {}).get("nom") or "Entreprise France",
                        orig_url,
                        location=f"{loc_lib}, France" if "france" not in loc_lib.lower() else loc_lib,
                        date=r.get("dateCreation"),
                        updated_at=r.get("dateActualisation"),
                        description=r.get("description") or "",
                        salary=sal_lib,
                    )
                    if job:
                        out.append(job)
            except Exception as e:
                print(f"[WARN] {label} ({kw}): {e}")
    except Exception as e:
        print(f"[WARN] {label}: {e}")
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
            for r in (data.get("data") or []):
                if not isinstance(r, dict):
                    continue
                # Les montants de l'API v2 4dayweek.io sont exprimés en centimes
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
            for r in (data.get("data") or []):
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

                norm = r.get("location_normalization") or {}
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
    """Identifie les nouvelles offres récentes, envoie les alertes et conserve l'ordre FIFO."""
    seen_set = set(prev_seen_list)
    updated_list = list(prev_seen_list)
    candidates: list[tuple[int, dict]] = []
    cutoff_dt = datetime.now(timezone.utc) - timedelta(days=ALERT_MAX_AGE_DAYS)

    for j in jobs:
        nu = normalize_url(j["url"])
        if nu in seen_set:
            continue
        seen_set.add(nu)
        updated_list.append(nu)

        if first_run:
            continue
        # Évite un flood d'alertes sur de vieilles offres lors de l'ajout d'un nouveau board ATS
        if j.get("date"):
            try:
                if datetime.fromisoformat(j["date"].replace("Z", "+00:00")) < cutoff_dt:
                    continue
            except Exception:
                pass
        score, is_target_geo_mode, is_restricted = quick_score(j)
        if score < MIN_ALERT_SCORE:
            continue
        if not is_target_geo_mode:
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
ATS_SOURCE_LABELS = {"Greenhouse", "Lever", "Ashby", "SmartRecruiters", "Recruitee", "Workable"}


def _job_richness(job: dict) -> tuple[int, int, int, int]:
    """Score de qualité pour garder la meilleure copie en cas de doublon multi-sources."""
    return (
        1 if job.get("sourceLabel") in ATS_SOURCE_LABELS else 0,
        1 if job.get("salary") else 0,
        len(job.get("description") or ""),
        1 if job.get("date") else 0,
    )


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

    # Déduplication intelligente : garde la copie la plus riche (ATS direct + salaire + desc)
    by_url: dict[str, dict] = {}
    by_pair: dict[str, dict] = {}
    for j in raw_jobs:
        nu = normalize_url(j["url"])
        loc_key = re.sub(r"[^a-z0-9]+", " ", j.get("location", "").lower()).strip()[:40]
        pk = f"{j['company'].lower()}::{j['title'].lower()}::{loc_key}"

        existing = by_url.get(nu) or by_pair.get(pk)
        if existing is None:
            by_url[nu] = j
            by_pair[pk] = j
        elif _job_richness(j) > _job_richness(existing):
            old_nu = normalize_url(existing["url"])
            old_loc = re.sub(r"[^a-z0-9]+", " ", existing.get("location", "").lower()).strip()[:40]
            old_pk = f"{existing['company'].lower()}::{existing['title'].lower()}::{old_loc}"
            by_url.pop(old_nu, None)
            by_pair.pop(old_pk, None)
            by_url[nu] = j
            by_pair[pk] = j

    deduped = list({id(v): v for v in by_url.values()}.values())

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
