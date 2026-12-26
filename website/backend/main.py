from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from sse_starlette.sse import EventSourceResponse
import asyncio
import json
import logging
import os
import re
import unicodedata

from services.ratelimit import get_client_ip, RateLimiter, raeume_regelmaessig
from services.claim_analyzer import analyze_claim
from services import _claim_speicher
from services._url_status import schuetze as _url_schutz
from services.pubmed import search_pubmed
from services.who import search_who
from services.ema import search_ema
from services.withdrawn_drugs import (
    claim_mentions_withdrawn_drugs_cached, search_withdrawn_drugs,
)
from services.ema_referrals import (
    claim_mentions_ema_referrals_cached, search_ema_referrals,
)
# Top-30-Sprint A (2026-05-23): 3 neue Live-/Static-Services
from services.itf_transport import (
    claim_mentions_itf_transport_cached, search_itf_transport,
)
from services.eter import claim_mentions_eter_cached, search_eter
from services.easie import claim_mentions_easie_cached, search_easie
# Top-30-Sprint B (2026-05-23): 6 neue Pack-Services
from services.awmf import claim_mentions_awmf_cached, search_awmf
from services.oeif_zara import claim_mentions_oeif_zara_cached, search_oeif_zara
from services.mipex import claim_mentions_mipex_cached, search_mipex
from services.climate_action_tracker import (
    claim_mentions_cat_cached, search_cat,
)
from services.iqs_bildung import (
    claim_mentions_iqs_bildung_cached, search_iqs_bildung,
)
from services.who_hearing import (
    claim_mentions_who_hearing_cached, search_who_hearing,
)
# Hard-to-Implement Quick-Wins (2026-05-23/24)
from services.ams_wifo import (
    claim_mentions_ams_wifo_cached, search_ams_wifo,
)
from services.rechnungshof_parteienfin import (
    claim_mentions_rechnungshof_parteienfin_cached,
    search_rechnungshof_parteienfin,
)
from services.efsa import search_efsa
from services.claimreview import search_claimreview
from services.copernicus import search_copernicus
from services.eurostat import search_eurostat
from services.eea import search_eea
from services.ecdc import search_ecdc
from services.ecb import search_ecb
from services.unhcr import search_unhcr
from services.cochrane import search_cochrane
from services.gadmo import search_gadmo
from services.oecd import search_oecd, _has_sdmx_keywords
from services.euvsdisinfo import search_euvsdisinfo, _is_disinfo_claim
from services.datacommons import search_datacommons
from services.who_europe import search_who_europe
from services.openalex import search_openalex
from services.worldbank import search_worldbank
from services.europe_pmc import search_europe_pmc
from services.clinicaltrials import search_clinicaltrials
from services.semantic_scholar import search_semantic_scholar
from services.energy_safety import search_energy_safety, _is_energy_safety_claim
from services.statistik_austria import search_statistik_austria, _is_austria_context, _match_keywords, VPI_KEYWORDS, HEALTH_EXP_KEYWORDS, MORTALITY_KEYWORDS, VGR_KEYWORDS, MIGRATION_KEYWORDS, NATURALIZATION_KEYWORDS, ARBEITSMARKT_KEYWORDS, ARMUT_KEYWORDS
from services.vdem import search_vdem, _claim_mentions_vdem
from services.transparency import search_transparency, _claim_mentions_cpi
from services.rsf import search_rsf, _claim_mentions_rsf
from services.sipri import search_sipri, _claim_mentions_sipri
from services.idea import search_idea, _claim_mentions_idea
from services.parlament_at import search_parlament_at, _claim_mentions_parlament
from services.geosphere import search_geosphere, _claim_mentions_climate as _claim_mentions_geosphere_climate, _detect_cities as _geosphere_detect_cities, _claim_mentions_austria as _geosphere_mentions_austria
from services.basg import search_basg, _claim_mentions_pharma as _claim_mentions_basg_pharma, _claim_mentions_austria as _basg_mentions_austria
from services.ris import search_ris, _claim_mentions_legal as _ris_mentions_legal, _claim_mentions_austria as _ris_mentions_austria, _extract_search_terms as _ris_extract_terms, _extract_topic_law_refs as _ris_topic_refs, _extract_law_paragraph_refs as _ris_para_refs
from services.volksbegehren import search_volksbegehren, claim_mentions_volksbegehren_cached
from services.wahlen import search_wahlen, claim_mentions_wahlen_cached
from services.abstimmungen import search_abstimmungen, claim_mentions_voting_cached
from services.at_factbook import search_at_factbook, claim_mentions_factbook_cached
from services.pks import search_pks, claim_mentions_pks_cached
from services.dach_factbook import search_dach_factbook, claim_mentions_dach_factbook_cached
from services.retraction_watch import search_retraction_watch, claim_mentions_retraction_watch_cached
from services.frontex import search_frontex, claim_mentions_frontex_cached
from services.at_faktencheck_rss import search_at_faktencheck_rss, claim_mentions_at_faktencheck_rss_cached
from services.wifo_ihs import search_wifo_ihs, claim_mentions_wifo_ihs_cached
from services.oenb import search_oenb, claim_mentions_oenb_cached
from services.mimikama import search_mimikama, claim_mentions_mimikama_cached
from services.biorxiv import search_biorxiv, claim_mentions_biorxiv_cached
from services.eu_courts import search_eu_courts, claim_mentions_eu_courts_cached
from services.eu_crime import search_eu_crime, claim_mentions_eu_crime_cached
from services.energy_charts import search_energy_charts, claim_mentions_energy_charts_cached
from services.medientransparenz import search_medientransparenz, claim_mentions_medientransparenz_cached
from services.rki_surveillance import search_rki_surveillance, claim_mentions_rki_surveillance_cached
from services.education_dach import search_education, claim_mentions_education_cached
from services.at_courts import search_at_courts, claim_mentions_at_courts_cached
from services.oecd_health import search_oecd_health, claim_mentions_oecd_health_cached
from services.housing_at import search_housing, claim_mentions_housing_cached
from services.transport_at import search_transport, claim_mentions_transport_cached
from services.esoterik_pack import search_esoterik, claim_mentions_esoterik_cached
from services.geschichte_pack import search_geschichte, claim_mentions_geschichte_cached
from services.verschwoerungen_pack import search_verschwoerungen, claim_mentions_verschwoerungen_cached
from services.tech_ki_pack import search_tech_ki, claim_mentions_tech_ki_cached
from services.gesundheits_autoritaeten_pack import search_gesundheits_autoritaeten, claim_mentions_gesundheits_autoritaeten_cached
from services.destatis import search_destatis, claim_mentions_destatis_cached
from services.tier_natur_pack import search_tier_natur, claim_mentions_tier_natur_cached
from services.ernaehrungs_pack import search_ernaehrung, claim_mentions_ernaehrung_cached
from services.recht_pack import search_recht, claim_mentions_recht_cached
from services.energie_klima_pack import search_energie_klima, claim_mentions_energie_klima_cached
from services.migration_pack import search_migration, claim_mentions_migration_cached
from services.geographie_pack import search_geographie, claim_mentions_geographie_cached
from services.eurobarometer import search_eurobarometer, claim_mentions_eurobarometer_cached
from services.finanzen_pack import search_finanzen, claim_mentions_finanzen_cached
from services.bildung_pack import search_bildung, claim_mentions_bildung_cached
from services.internationale_quellen import search_internationale_quellen, claim_mentions_internationale_quellen_cached
from services.sport_fitness_pack import search_sport_fitness, claim_mentions_sport_fitness_cached
from services.kunst_kultur_pack import search_kunst_kultur, claim_mentions_kunst_kultur_cached
from services.geschichts_mythen2_pack import search_geschichts_mythen2, claim_mentions_geschichts_mythen2_cached
from services.reproduktion_pack import search_reproduktion, claim_mentions_reproduktion_cached
from services.onkologie_pack import search_onkologie, claim_mentions_onkologie_cached
from services.mental_health_pack import search_mental_health, claim_mentions_mental_health_cached
from services.substanzen_pack import search_substanzen, claim_mentions_substanzen_cached
from services.digital_familie_pack import search_digital_familie, claim_mentions_digital_familie_cached
from services.geldanlage_pack import search_geldanlage, claim_mentions_geldanlage_cached
from services.alltags_mythen_pack import search_alltags_mythen, claim_mentions_alltags_mythen_cached
from services.verkehrssicherheit_pack import search_verkehrssicherheit, claim_mentions_verkehrssicherheit_cached
from services.tierhaltung_pack import search_tierhaltung, claim_mentions_tierhaltung_cached
from services.cybersecurity_pack import search_cybersecurity, claim_mentions_cybersecurity_cached
from services.lebensmittel_pack import search_lebensmittel, claim_mentions_lebensmittel_cached
from services.gleichstellung_pack import search_gleichstellung, claim_mentions_gleichstellung_cached
from services.eige import search_eige
from services.religionsgemeinschaften_pack import search_religionsgemeinschaften, claim_mentions_religionsgemeinschaften_cached
from services.wirtschaftspolitik_pack import search_wirtschaftspolitik, claim_mentions_wirtschaftspolitik_cached
from services.wohnen_pack import search_wohnen, claim_mentions_wohnen_cached
from services.arbeitsmarkt_pack import search_arbeitsmarkt, claim_mentions_arbeitsmarkt_cached
from services.mobilitaet_pack import search_mobilitaet, claim_mentions_mobilitaet_cached
from services.datenschutz_pack import search_datenschutz, claim_mentions_datenschutz_cached
from services.sozialstaat_pack import search_sozialstaat, claim_mentions_sozialstaat_cached
from services.demokratie_pack import search_demokratie, claim_mentions_demokratie_cached
from services.landwirtschaft_pack import search_landwirtschaft, claim_mentions_landwirtschaft_cached
from services.welthandel_pack import search_welthandel, claim_mentions_welthandel_cached
from services.inklusion_pack import search_inklusion, claim_mentions_inklusion_cached
from services.sicherheitspolitik_pack import search_sicherheitspolitik, claim_mentions_sicherheitspolitik_cached
from services.owid import search_owid
from services.wayback import search_wayback, claim_has_url_cached
from services.crossref import search_crossref, _claim_mentions_paper as _claim_mentions_crossref, _extract_dois
from services.openaq import search_openaq, claim_mentions_air_quality
from services.wikidata import search_wikidata, claim_triggers_wikidata
from services.freedom_house import search_freedom_house, claim_mentions_freedom_house_cached
from services.gbif import search_gbif, claim_triggers_gbif
from services.cordis import search_cordis, claim_triggers_cordis
from services.arxiv import search_arxiv, _claim_mentions_preprint_research, _extract_arxiv_ids
from services.uncomtrade import search_uncomtrade, claim_mentions_trade
from services.dbnomics import search_dbnomics, claim_mentions_dbnomics_cached
from services.osv import search_osv, claim_mentions_osv_cached
from services.nvd import search_nvd, claim_mentions_nvd_cached
from services.eric import search_eric, claim_mentions_eric_cached
from services.faostat import search_faostat, claim_mentions_faostat_cached
from services.doab import search_doab, claim_mentions_doab_cached
from services.getty import search_getty, claim_mentions_getty_cached
from services.mitre_attack import search_mitre_attack, claim_mentions_mitre_cached
from services.aiid import search_aiid, claim_mentions_aiid_cached
from services.edpb import search_edpb, claim_mentions_edpb_cached
from services.wgi import search_wgi, claim_mentions_wgi_cached
from services.imf import search_imf, claim_mentions_imf_cached
from services.bis import search_bis, claim_mentions_bis_cached
from services.ilostat import search_ilostat, claim_mentions_ilostat_cached
from services.irena import search_irena, claim_mentions_irena_cached
from services.unece import search_unece, claim_mentions_unece_cached
from services.nominatim import search_nominatim, claim_mentions_nominatim_cached
from services.observatory import search_observatory, claim_mentions_observatory_cached
from services.defillama import search_defillama, claim_mentions_defillama_cached
from services.oecd_sdmx import search_oecd_sdmx, claim_mentions_oecd_sdmx_cached
from services.spartacus import search_spartacus, claim_mentions_spartacus_cached
from services.uba_klima import search_uba_klima, claim_mentions_uba_cached
from services.oenb_sdmx import search_oenb_sdmx, claim_mentions_oenb_sdmx_cached
from services.wits import search_wits, claim_mentions_wits_cached
from services.cams import search_cams, claim_mentions_cams_cached
from services.era5 import search_era5, claim_mentions_era5_cached
from services.cepii import search_cepii, claim_mentions_cepii_cached
from services.ucdp import search_ucdp, claim_mentions_ucdp_cached
from services.unesco_uis import search_unesco_uis, claim_mentions_unesco_uis_cached
from services.openfda import search_openfda, claim_mentions_openfda_cached
from services.iucn import search_iucn, claim_mentions_iucn_cached
from services.europeana import search_europeana, claim_mentions_europeana_cached
from services.fred import search_fred, claim_mentions_fred_cached
from services.noaa import search_noaa, claim_mentions_noaa_cached
from services.geonames import search_geonames, claim_mentions_geonames_cached
from services.uspstf import search_uspstf, claim_mentions_uspstf_cached
from services.dpla import search_dpla, claim_mentions_dpla_cached
from services.cites import search_cites, claim_mentions_cites_cached
from services.ahrq import search_ahrq, claim_mentions_ahrq_cached
from services.world_heritage import search_world_heritage, claim_mentions_world_heritage_cached
from services.wcag22 import search_wcag22, claim_mentions_wcag22_cached, fetch_wcag22
from services.global_carbon_budget import search_global_carbon_budget, claim_mentions_gcb_cached
from services.edgar import search_edgar, claim_mentions_edgar_cached
from services.polity5 import search_polity5, claim_mentions_polity5_cached
from services.bti import search_bti, claim_mentions_bti_cached
from services.wjp_rol import search_wjp_rol, claim_mentions_wjp_cached
from services.constitute import search_constitute, claim_mentions_constitute_cached
from services.parlgov import search_parlgov, claim_mentions_parlgov_cached
from services.wid import search_wid, claim_mentions_wid_cached
from services.eba import search_eba, claim_mentions_eba_cached
from services.nber import search_nber, claim_mentions_nber_cached
from services.webaim import search_webaim, claim_mentions_webaim_cached
from services.espon import search_espon, claim_mentions_espon_cached
from services.arda import search_arda, claim_mentions_arda_cached
from services.cara import search_cara, claim_mentions_cara_cached
from services.oeaw_epub import search_oeaw_epub, claim_mentions_oeaw_cached
from services.idmc import search_idmc, claim_mentions_idmc_cached
from services.gdelt import search_gdelt
from services.wikipedia import search_wikipedia
from services.medlineplus import search_medlineplus
from services.cdc_newsroom import search_cdc_newsroom
from services.cdc_open_data import search_cdc_open_data
from services.clinvar import search_clinvar
from services.snopes import search_snopes
from services.correctiv import search_correctiv
from services.full_fact import search_full_fact
from services.bellingcat import search_bellingcat
from services.factcheck_org import search_factcheck_org
from services.cache import get as cache_get, put as cache_put
from services.synthesizer import synthesize_results
from services.ner import enrich_entities
from services.data_updater import prefetch_all, start_background_updates, stop_background_updates

logging.basicConfig(level=logging.INFO)

# Muss NACH basicConfig stehen (die Handler muessen existieren) und VOR dem
# ersten HTTP-Aufruf: httpx loggt jede Request-URL auf INFO, und mehrere
# Konnektoren tragen ihren API-Key als Query-Parameter.
# Das Datei-Log (30 Tage, ueberlebt den Deploy) MUSS vor der Redaktion
# haengen — die umhuellt nur Handler, die es beim Installieren schon gibt.
from services._log_datei import richte_datei_log_ein as _datei_log_einrichten
_LOG_DATEI = _datei_log_einrichten()
from services._log_redaktion import installiere as _redaktion_installieren
from services._log_redaktion import ANFRAGE_FELDER, merke_anfrage
_ANZAHL_GEHEIMNISSE = _redaktion_installieren()

logger = logging.getLogger("evidora")
logger.info("Log-Redaktion aktiv: %d Geheimnisse werden geschwaerzt",
            _ANZAHL_GEHEIMNISSE)
logger.info("Datei-Log: %s", _LOG_DATEI or "aus (kein Verzeichnis)")

app = FastAPI(title="Evidora API")

ALLOWED_ORIGINS = os.getenv("ALLOWED_ORIGINS", "http://localhost:3000").split(",")

app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_methods=["*"],
    allow_headers=["*"],
)


# Kennwerte der IPs spaetestens HOECHSTDAUER_S nach der letzten Pruefung
# aus dem Speicher — auch ohne neue Anfrage (services/ratelimit.py).
_raeum_task = None


@app.on_event("startup")
async def rate_limit_raeumen_starten():
    global _raeum_task
    _raeum_task = asyncio.create_task(raeume_regelmaessig(_rate_limiter))


# Claims und Suchbegriffe spaetestens HOECHSTDAUER_S nach der Pruefung aus dem
# Speicher — auch ohne neue Anfrage (services/_claim_speicher.py).
_claim_raeum_task = None


@app.on_event("startup")
async def claim_speicher_raeumen_starten():
    global _claim_raeum_task
    _claim_raeum_task = asyncio.create_task(_claim_speicher.raeume_regelmaessig())


@app.on_event("startup")
async def startup_prefetch():
    """Prefetch external CSV data and start background refresh loop."""
    await prefetch_all()
    start_background_updates()


@app.on_event("shutdown")
async def shutdown_updater():
    stop_background_updates()


class ClaimRequest(BaseModel):
    claim: str


# --- Input validation ---
MAX_CLAIM_LENGTH = 500  # characters — claims are single statements, not essays

# Control characters and dangerous Unicode categories to strip
_UNSAFE_UNICODE_CATS = {"Cc", "Cf", "Co", "Cs"}  # control, format, private use, surrogate


def _sanitize_claim(text: str) -> str:
    """Sanitize user claim: strip control chars, normalize Unicode, limit length."""
    # Normalize Unicode (NFC = canonical composition)
    text = unicodedata.normalize("NFC", text)
    # Strip control characters and zero-width chars (keep newlines/tabs for readability)
    text = "".join(
        ch for ch in text
        if unicodedata.category(ch) not in _UNSAFE_UNICODE_CATS or ch in ("\n", "\t")
    )
    # Collapse whitespace
    text = re.sub(r"\s+", " ", text).strip()
    # Enforce length limit
    return text[:MAX_CLAIM_LENGTH]


# --- Rate limiting ---
RATE_LIMIT = int(os.getenv("RATE_LIMIT", "10"))
RATE_WINDOW = int(os.getenv("RATE_WINDOW", "60"))  # seconds
# Optional bypass for local stress tests / batch validations.
# Set EVIDORA_TEST_API_KEY in the environment (or compose) and pass it via
# the X-Evidora-Test-Key header — requests with a matching header skip the
# per-IP rate limit. The key is treated as a server-side secret; if the env
# is unset/empty, NO bypass is possible.
TEST_API_KEY = os.getenv("EVIDORA_TEST_API_KEY", "").strip()

# Rate-Limit-Keying über X-Real-IP (vom Trusted-Host-nginx gesetzt,
# nicht fälschbar) statt über den client-kontrollierten X-Forwarded-For.
# Logik + Trust-Modell in services/ratelimit.py (Audit-Befunde #2/#4).
_rate_limiter = RateLimiter(RATE_LIMIT, RATE_WINDOW)


def _has_test_bypass(request: Request) -> bool:
    """True if the request carries a valid test-API-key header."""
    if not TEST_API_KEY:
        return False
    presented = request.headers.get("x-evidora-test-key", "").strip()
    # Constant-time compare to avoid timing leaks
    if not presented or len(presented) != len(TEST_API_KEY):
        return False
    diff = 0
    for a, b in zip(presented, TEST_API_KEY):
        diff |= ord(a) ^ ord(b)
    return diff == 0


@app.post("/api/check")
async def check_claim(request: Request):
    client_ip = get_client_ip(
        request.headers, request.client.host if request.client else None)
    if not _has_test_bypass(request) and not _rate_limiter.allow(client_ip):
        raise HTTPException(status_code=429, detail="Zu viele Anfragen. Bitte warte einen Moment.")

    body = await request.json()
    lang = body.get("lang", "de") if body.get("lang") in ("de", "en") else "de"
    raw_claim = body.get("claim", "")
    if not isinstance(raw_claim, str):
        raise HTTPException(status_code=400, detail="Invalid claim format.")
    if len(raw_claim) > MAX_CLAIM_LENGTH:
        raise HTTPException(
            status_code=400,
            detail=f"Claim too long (max {MAX_CLAIM_LENGTH} characters)."
            if lang == "en" else
            f"Behauptung zu lang (max. {MAX_CLAIM_LENGTH} Zeichen).",
        )
    claim = _sanitize_claim(raw_claim)
    if not claim:
        raise HTTPException(status_code=400, detail="Claim must not be empty." if lang == "en" else "Behauptung darf nicht leer sein.")
    if len(claim) < 10 or len(claim.split()) < 2:
        raise HTTPException(status_code=400, detail="Claim too short — please enter at least 2 words." if lang == "en" else "Behauptung zu kurz — bitte mindestens 2 Wörter eingeben.")

    async def event_stream():
        # Die Datenschutzerklaerung sagt, eingegebene Behauptungen werden
        # nicht geloggt. Ab hier schwaerzt die Log-Redaktion die Woerter des
        # Claims in jeder Zeile — auch in den URLs, die httpx protokolliert.
        # Siehe services/_log_redaktion.py, „DIE ANFRAGE SELBST".
        merke_anfrage(claim)
        # Hebel #4: Verdict-Cache mit semantischer Aehnlichkeit. Vor der
        # gesamten Pipeline (Analyzer + Datenquellen + Synthesizer)
        # pruefen, ob ein gleicher oder fast-gleicher Claim bereits
        # gecacht ist. Bei Hit: gesamte Pipeline ueberspringen,
        # Antwort in <100 ms statt 8-15 s.
        from services import verdict_cache as _vc
        cached_result = _vc.get(claim, lang)
        if cached_result is not None:
            # Auch ein Treffer aus dem Cache darf keinen inzwischen als tot
            # bestaetigten Link zeigen (Laufzeit-Schutz, Messung U).
            await _url_schutz(cached_result)
            yield {"event": "step", "data": json.dumps({"step": "analyze"})}
            yield {"event": "step", "data": json.dumps({"step": "cache_hit"})}
            yield {"event": "result",
                   "data": json.dumps(cached_result, ensure_ascii=False)}
            yield {"event": "done", "data": "{}"}
            return

        # Step 1: Analyze claim with Mistral
        yield {"event": "step", "data": json.dumps({"step": "analyze"})}
        try:
            logger.info(f"Analyzing claim (category pending, {len(claim)} chars)")
            analysis = await analyze_claim(claim)
            analysis = enrich_entities(claim, analysis)
            # Preserve the user's original (sanitized) input separately from
            # the LLM-normalized claim. Services that rely on specific
            # phrasing (e.g. the EU-cohort trigger "als die EU") must check
            # the original text because the analyzer may paraphrase away
            # exactly those comparative markers.
            analysis["original_claim"] = claim
            # Die Suchbegriffe der Analyse stehen gleich in den Request-URLs.
            merke_anfrage({k: analysis.get(k) for k in ANFRAGE_FELDER})
            logger.info(f"Analysis done: category={analysis.get('category')}, confidence={analysis.get('confidence')}, entities={len(analysis.get('entities') or [])}")
        except ValueError as e:
            if "MISTRAL_CREDITS_EXHAUSTED" in str(e):
                logger.error("Mistral API credits exhausted")
                yield {"event": "error", "data": json.dumps({"detail": "MISTRAL_CREDITS_EXHAUSTED"})}
                return
            # Any other ValueError (e.g. "Mistral returned unparseable response")
            # MUST emit a clean error event — re-raising terminates the SSE
            # stream uncleanly and surfaces as "Error in input stream" in
            # Firefox, which is unhelpful for users.
            logger.error(f"Claim analysis ValueError: {e}", exc_info=True)
            yield {"event": "error", "data": json.dumps({"detail": "Fehler bei der Claim-Analyse. Bitte erneut versuchen." if lang == "de" else "Claim analysis failed. Please try again."})}
            return
        except Exception:
            logger.error("Claim analysis failed", exc_info=True)
            yield {"event": "error", "data": json.dumps({"detail": "Fehler bei der Claim-Analyse. Bitte erneut versuchen." if lang == "de" else "Claim analysis failed. Please try again."})}
            return

        # Step 2: Query sources in parallel (with caching)
        yield {"event": "step", "data": json.dumps({"step": "search"})}

        async def cached(source_name: str, fn, analysis: dict) -> dict:
            hit = cache_get(source_name, analysis)
            if hit is not None:
                return hit
            result = await fn(analysis)
            cache_put(source_name, analysis, result)
            return result

        # PubMed only for categories where medical/scientific literature is relevant
        pubmed_categories = {"health", "climate", "medication", "demographics", "energy", "other"}
        tasks = []
        queried_names = []
        if analysis.get("category") in pubmed_categories:
            tasks.append(cached("PubMed", search_pubmed, analysis))
            queried_names.append("PubMed")
            tasks.append(cached("Cochrane", search_cochrane, analysis))
            queried_names.append("Cochrane")
        tasks.append(cached("ClaimReview", search_claimreview, analysis))
        queried_names.append("Europäische Faktenchecker")
        tasks.append(cached("GADMO", search_gadmo, analysis))
        queried_names.append("GADMO Faktenchecks")
        tasks.append(cached("DataCommons", search_datacommons, analysis))
        queried_names.append("DataCommons ClaimReview")
        if analysis.get("who_relevant"):
            tasks.append(cached("WHO", search_who, analysis))
            queried_names.append("WHO")
        if analysis.get("ema_relevant"):
            tasks.append(cached("EMA", search_ema, analysis))
            queried_names.append("EMA")
        # Wikipedia withdrawn-drugs ergänzt EMA bei national-zugelassenen
        # historischen Rückzügen (Vioxx 2004 worldwide, Avandia 2010 EU,
        # Trasylol 2008 US). Trigger durch claim-mentions-cached, nicht
        # analyzer-flag, weil viele Withdrawn-Claims (z.B. "Vioxx ist
        # zugelassen") nicht über ema_relevant=true gehen.
        if claim_mentions_withdrawn_drugs_cached(claim):
            tasks.append(cached(
                "Wikipedia: Withdrawn Drugs",
                search_withdrawn_drugs, analysis,
            ))
            queried_names.append("Wikipedia: Withdrawn Drugs")
        # EMA-Referrals (Art. 20/30/31/107i): laufende und abgeschlossene
        # Sicherheits-Bewertungs-Verfahren — Caveat-Counter-Evidence bei
        # "X ist sicher"-Claims über Wirkstoffe mit bekannter
        # Sicherheits-Historie (Valproat-Schwangerschaft, Topiramat,
        # Pseudoephedrin, Diane-35, Hydroxyzin-QT etc.).
        if claim_mentions_ema_referrals_cached(claim):
            tasks.append(cached(
                "EMA Referrals",
                search_ema_referrals, analysis,
            ))
            queried_names.append("EMA Referrals")
        # ITF/OECD IRTAD Road Safety — Verkehrstote, Unfälle, Sicherheits-
        # Raten pro 100.000 Einwohner. 55-59 Länder × 2020-2024.
        if claim_mentions_itf_transport_cached(claim):
            tasks.append(cached(
                "ITF/OECD IRTAD",
                search_itf_transport, analysis,
            ))
            queried_names.append("ITF/OECD IRTAD")
        # ETER European Tertiary Education Register — Hochschul-Stats
        # (Studierende, Personal, Forschungs-Output). Static 2021-Snapshot,
        # CC BY 4.0.
        if claim_mentions_eter_cached(claim):
            tasks.append(cached(
                "ETER Hochschulen",
                search_eter, analysis,
            ))
            queried_names.append("ETER Hochschulen")
        # EASIE European Agency Statistics on Inclusive Education —
        # Inklusions-/Sonderpädagogik-Quoten 32 EU/EFTA/WB-Länder.
        # Static 2018/2019-Snapshot, CC BY-NC-ND 4.0.
        if claim_mentions_easie_cached(claim):
            tasks.append(cached(
                "EASIE Inklusive Bildung",
                search_easie, analysis,
            ))
            queried_names.append("EASIE Inklusive Bildung")
        # AWMF Leitlinienregister (DE) — 31 medizinische S1/S2/S3-Leitlinien
        # (Diabetes, Hypertonie, Onkologie, Psychiatrie etc.).
        if claim_mentions_awmf_cached(claim):
            tasks.append(cached(
                "AWMF Leitlinien", search_awmf, analysis,
            ))
            queried_names.append("AWMF Leitlinien")
        # ÖIF + ZARA (AT) — Migration/Integration: 15 ÖIF-Statistik-facts
        # + 5 ZARA-Methodik-facts mit NGO-Bias-Disclaimer.
        if claim_mentions_oeif_zara_cached(claim):
            tasks.append(cached(
                "ÖIF/ZARA Migration", search_oeif_zara, analysis,
            ))
            queried_names.append("ÖIF/ZARA Migration")
        # MIPEX Migrant Integration Policy Index — 22 Länder × 8 Politik-
        # bereiche (2020). DESKRIPTIV-only, kein STRUKT-Override. AUDIT-FLAG
        # für LLM-Approximation (Sprint-B-Followup: offizielles Excel
        # gegenchecken).
        if claim_mentions_mipex_cached(claim):
            tasks.append(cached(
                "MIPEX", search_mipex, analysis,
            ))
            queried_names.append("MIPEX")
        # Climate Action Tracker — 41 Länder × 4 Bewertungs-Dimensionen
        # (Overall/Targets/Policies/Fair Share). CAT-Skala wortwörtlich,
        # KEIN eigenes Custom-Label. AUDIT-FLAG für LLM-Approximation.
        if claim_mentions_cat_cached(claim):
            tasks.append(cached(
                "Climate Action Tracker", search_cat, analysis,
            ))
            queried_names.append("Climate Action Tracker")
        # IQS Nationaler Bildungsbericht AT (2024) — 10 facts: PISA,
        # Bildungsausgaben, Ganztagsschule, Lehrer-Mangel, SPF-Bestand,
        # komplementär zu education_dach (TIMSS/PIRLS).
        if claim_mentions_iqs_bildung_cached(claim):
            tasks.append(cached(
                "IQS Bildung AT", search_iqs_bildung, analysis,
            ))
            queried_names.append("IQS Bildung AT")
        # WHO World Report on Hearing 2021 — 16 facts: globale Hörverlust-
        # Prävalenz, PHL, Tinnitus, Cochlea-Implantate, Demenz-Risiko.
        if claim_mentions_who_hearing_cached(claim):
            tasks.append(cached(
                "WHO Hearing", search_who_hearing, analysis,
            ))
            queried_names.append("WHO Hearing")
        # AMS via WIFO/Jahresbericht — AT-Arbeitslosenquote nach AMS-Methodik
        # (national), inkl. Bundesland-Spread + ILO/Eurostat-Vergleich.
        # Quick-Win für Hard-to-Implement-AMS-Lücke (Static-Snapshot 2024).
        if claim_mentions_ams_wifo_cached(claim):
            tasks.append(cached(
                "AMS via WIFO", search_ams_wifo, analysis,
            ))
            queried_names.append("AMS via WIFO")
        # Rechnungshof Parteienfinanzierung AT — 11 facts: Bundes-Parteien-
        # förderung 2024 (37,2 Mio EUR), Wahlkampfkosten-Grenze, Spenden-
        # Schwellen § 6 PartG, Sanktionen. Deskriptiv-only, kein STRUKT.
        if claim_mentions_rechnungshof_parteienfin_cached(claim):
            tasks.append(cached(
                "Rechnungshof Parteienfinanzierung",
                search_rechnungshof_parteienfin, analysis,
            ))
            queried_names.append("Rechnungshof Parteienfinanzierung")
        if analysis.get("efsa_relevant"):
            tasks.append(cached("EFSA", search_efsa, analysis))
            queried_names.append("EFSA")
        if analysis.get("climate_relevant"):
            tasks.append(cached("Copernicus", search_copernicus, analysis))
            queried_names.append("Copernicus")
        if analysis.get("eurostat_relevant"):
            tasks.append(cached("Eurostat", search_eurostat, analysis))
            queried_names.append("Eurostat (EU)")
        if analysis.get("eea_relevant"):
            tasks.append(cached("EEA", search_eea, analysis))
            queried_names.append("EEA")
        if analysis.get("ecdc_relevant"):
            tasks.append(cached("ECDC", search_ecdc, analysis))
            queried_names.append("ECDC")
        if analysis.get("ecb_relevant"):
            tasks.append(cached("ECB", search_ecb, analysis))
            queried_names.append("EZB")
        if analysis.get("unhcr_relevant"):
            tasks.append(cached("UNHCR", search_unhcr, analysis))
            queried_names.append("UNHCR")
        if analysis.get("oecd_relevant") or analysis.get("category") == "education" or _has_sdmx_keywords(claim):
            tasks.append(cached("OECD", search_oecd, analysis))
            queried_names.append("OECD")
        if analysis.get("who_europe_relevant"):
            tasks.append(cached("WHO_Europe", search_who_europe, analysis))
            queried_names.append("WHO Europe (HFA)")
        if _is_disinfo_claim(analysis):
            tasks.append(cached("EUvsDisinfo", search_euvsdisinfo, analysis))
            queried_names.append("EUvsDisinfo")
        if analysis.get("worldbank_relevant"):
            tasks.append(cached("WorldBank", search_worldbank, analysis))
            queried_names.append("World Bank")
        if _is_energy_safety_claim(analysis):
            tasks.append(cached("EnergySafety", search_energy_safety, analysis))
            queried_names.append("OWID Energy Safety")
        # Statistik Austria: Austrian VPI/inflation or health expenditure claims
        _claim_lower = claim.lower()
        if _is_austria_context(_claim_lower) and (
            _match_keywords(_claim_lower, VPI_KEYWORDS)
            or _match_keywords(_claim_lower, HEALTH_EXP_KEYWORDS)
            or _match_keywords(_claim_lower, MORTALITY_KEYWORDS)
            or _match_keywords(_claim_lower, VGR_KEYWORDS)
            or _match_keywords(_claim_lower, MIGRATION_KEYWORDS)
            or _match_keywords(_claim_lower, NATURALIZATION_KEYWORDS)
            or _match_keywords(_claim_lower, ARBEITSMARKT_KEYWORDS)
            or _match_keywords(_claim_lower, ARMUT_KEYWORDS)
        ):
            tasks.append(cached("StatistikAustria", search_statistik_austria, analysis))
            queried_names.append("Statistik Austria")
        # V-Dem: Demokratie-Qualität (liberal, elektoral, partizipativ)
        if _claim_mentions_vdem(claim):
            tasks.append(cached("V-Dem", search_vdem, analysis))
            queried_names.append("V-Dem")
        # Transparency International: Corruption Perception Index
        if _claim_mentions_cpi(claim):
            tasks.append(cached("Transparency", search_transparency, analysis))
            queried_names.append("Transparency International")
        # RSF: Pressefreiheits-Index
        if _claim_mentions_rsf(claim):
            tasks.append(cached("RSF", search_rsf, analysis))
            queried_names.append("Reporter ohne Grenzen (RSF)")
        # SIPRI: Militärausgaben (absolut, % BIP, % Staatsausgaben)
        if _claim_mentions_sipri(claim):
            tasks.append(cached("SIPRI", search_sipri, analysis))
            queried_names.append("SIPRI")
        # IDEA: Wahlbeteiligung bei Parlamentswahlen (registrierte + VAP)
        if _claim_mentions_idea(claim):
            tasks.append(cached("IDEA", search_idea, analysis))
            queried_names.append("IDEA Voter Turnout")
        # Parlament.gv.at: Aktuelle Nationalrat-Klubstärken (AT-spezifisch)
        if _claim_mentions_parlament(claim):
            tasks.append(cached("ParlamentAT", search_parlament_at, analysis))
            queried_names.append("Parlament.gv.at")
        # GeoSphere Austria: Stations-Klimadaten für AT-Städte
        # (selektives Triggering: Klima-Keyword + AT-Stadt oder Österreich-Bezug)
        if _claim_mentions_geosphere_climate(claim) and (
            _geosphere_detect_cities(claim) or _geosphere_mentions_austria(analysis)
        ):
            tasks.append(cached("GeoSphere", search_geosphere, analysis))
            queried_names.append("GeoSphere Austria")
        # BASG: AT-spezifische Arzneimittel-/Medizinprodukt-Sicherheitsmeldungen
        # (selektives Triggering: Pharma-Keyword/Drug-Entity + Österreich-Bezug)
        if _claim_mentions_basg_pharma(claim, analysis) and _basg_mentions_austria(analysis):
            tasks.append(cached("BASG", search_basg, analysis))
            queried_names.append("BASG")
        # RIS: Bundesgesetzblatt / österreichisches Bundesrecht
        # (selektives Triggering: Legal-Keyword + AT-Kontext + irgendein
        # auswertbarer Suchpfad — Suchterm, Topic-Ref oder §-Ref).
        # Bug T: Topic-Refs ohne Suchterm wurden vorher ignoriert; jetzt
        # triggert RIS auch für Claims wie "Verfassung setzt auf
        # Stärkeverhältnisse" (kein Compound, aber B-VG-Topic match).
        if (_ris_mentions_legal(claim) and _ris_mentions_austria(analysis)
                and (_ris_extract_terms(analysis)
                     or _ris_topic_refs(claim)
                     or _ris_para_refs(claim))):
            tasks.append(cached("RIS", search_ris, analysis))
            queried_names.append("RIS")
        # BMI Volksbegehren: AT-Bundes-Volksbegehren (selektives Triggering:
        # VBG-Keyword + AT-Kontext oder bekannter VBG-Name + Jahreszahl)
        if claim_mentions_volksbegehren_cached(claim):
            tasks.append(cached("Volksbegehren", search_volksbegehren, analysis))
            queried_names.append("BMI Volksbegehren")
        # BMI Wahlen: NRW + BPW + EUW Bundesergebnisse (selektives Triggering:
        # Wahltyp/-Keyword + AT-Kontext, oder Partei/Kandidat + Jahr + AT)
        if claim_mentions_wahlen_cached(claim):
            tasks.append(cached("Wahlen", search_wahlen, analysis))
            queried_names.append("BMI Wahlen")
        # Parlament Abstimmungen: NR-Beschlüsse seit 2017 mit Klub-Voting
        # (selektives Triggering: Voting-Keyword + AT-Kontext)
        if claim_mentions_voting_cached(claim):
            tasks.append(cached("Abstimmungen", search_abstimmungen, analysis))
            queried_names.append("Parlament Abstimmungen")
        # AT Factbook: kuratierte AT-Faktoide (Religion Wiener Pflichtschulen,
        # Bundesförderungen-Zeitreihe). Static-curated, manuell aktualisiert.
        if claim_mentions_factbook_cached(claim):
            tasks.append(cached("AT Factbook", search_at_factbook, analysis))
            queried_names.append("AT Factbook")
        # BKA PKS: Polizeiliche Kriminalstatistik + Lagebericht Suchtmittel
        # (statisch curated aus den jährlichen BKA-PDF-Berichten).
        if claim_mentions_pks_cached(claim):
            tasks.append(cached("BKA PKS", search_pks, analysis))
            queried_names.append("BKA Polizeiliche Kriminalstatistik")
        # DACH Factbook: kuratierte DE-/CH-Faktoide für Boulevard-Falsch-
        # meldungen aus Bild, Blick, AfD-/SVP-Aussagen (BAMF, Bürgergeld,
        # Heizung, AHV, CORRECTIV-Counter).
        if claim_mentions_dach_factbook_cached(claim):
            tasks.append(cached("DACH Factbook", search_dach_factbook, analysis))
            queried_names.append("DACH Factbook")
        # Retraction Watch: Zurückgezogene wissenschaftliche Studien
        # (Wakefield 2010 MMR/Autismus, Surgisphere 2020 Hydroxychloroquin,
        # Schön-Skandal etc.).
        if claim_mentions_retraction_watch_cached(claim):
            tasks.append(cached("Retraction Watch", search_retraction_watch, analysis))
            queried_names.append("Retraction Watch")
        # Frontex: EU-Grenzschutz-Statistiken (irreguläre Grenzübertritte,
        # Routen-Aufschlüsselung, Mittelmeer-Tote).
        if claim_mentions_frontex_cached(claim):
            tasks.append(cached("Frontex", search_frontex, analysis))
            queried_names.append("Frontex")
        # AT-Faktencheck-RSS-Aggregator (APA + Kontrast). Reranker
        # filtert thematisch (FACTCHECK_THRESHOLD).
        if claim_mentions_at_faktencheck_rss_cached(claim):
            tasks.append(cached("AT-Faktencheck-RSS", search_at_faktencheck_rss, analysis))
            queried_names.append("AT-Faktencheck-RSS")
        # WIFO + IHS Konjunkturprognosen (Österreichs Wirtschaftsforschungs-
        # institute; BIP, Inflation, Arbeitslosigkeit, Rezession).
        if claim_mentions_wifo_ihs_cached(claim):
            tasks.append(cached("WIFO + IHS", search_wifo_ihs, analysis))
            queried_names.append("WIFO + IHS")
        # OeNB — Österreichische Nationalbank (EZB-Leitzins, Inflations-
        # Prognose, Wechselkurse, Euro-Austritts-Counter).
        if claim_mentions_oenb_cached(claim):
            tasks.append(cached("OeNB", search_oenb, analysis))
            queried_names.append("OeNB")
        # Mimikama — DACH Hoax-Faktencheck (Social-Media-Hoaxes,
        # Verschwörungs-Klassiker, KI-generierte Inhalte).
        if claim_mentions_mimikama_cached(claim):
            tasks.append(cached("Mimikama", search_mimikama, analysis))
            queried_names.append("Mimikama")
        # 5 internationale Fact-Check-RSS-Quellen — multipliziert die
        # Reichweite ALLER Themen mit den größten externen Faktencheck-
        # Datenbanken. Service-Helper filtert clientseitig nach
        # Entity/Query-Match — feuert nur, wenn analysis Entities ODER
        # pubmed/factcheck-Queries enthält (also fast immer).
        if (analysis or {}).get("entities") or (analysis or {}).get("pubmed_queries") or (analysis or {}).get("factcheck_queries"):
            # Snopes — größte EN-Faktencheck-DB (Mikkelson 1994, IFCN).
            tasks.append(cached("Snopes", search_snopes, analysis))
            queried_names.append("Snopes")
            # Correctiv — DE-Recherchezentrum, IFCN, investigative + Faktenchecks.
            tasks.append(cached("Correctiv", search_correctiv, analysis))
            queried_names.append("Correctiv")
            # Full Fact — UK-unabhängiges Faktencheck-Charity, IFCN.
            tasks.append(cached("FullFact", search_full_fact, analysis))
            queried_names.append("Full Fact")
            # Bellingcat — Open-Source-Investigative (OSINT), Geopolitik + Visuals.
            tasks.append(cached("Bellingcat", search_bellingcat, analysis))
            queried_names.append("Bellingcat")
            # FactCheck.org — Annenberg Public Policy Center (Univ. Pennsylvania).
            tasks.append(cached("FactCheckOrg", search_factcheck_org, analysis))
            queried_names.append("FactCheck.org")
        # bioRxiv/medRxiv — Preprint-Server (frische Lebenswissenschafts-
        # Studien vor Peer-Review). Caveat im Output-Indikator.
        if claim_mentions_biorxiv_cached(claim):
            tasks.append(cached("bioRxiv/medRxiv", search_biorxiv, analysis))
            queried_names.append("bioRxiv/medRxiv")
        # EuGH (CURIA) + EGMR (HUDOC) — Schlüsselurteile, die Boulevard
        # / FPÖ-Medien regelmäßig verfälscht zitieren.
        if claim_mentions_eu_courts_cached(claim):
            tasks.append(cached("EuGH+EGMR", search_eu_courts, analysis))
            queried_names.append("EuGH+EGMR")
        # Eurostat Crime + BKA-DE/BMI-AT PKS — Tötungsdelikte EU-Vergleich,
        # Migrant-Tatverdächtigen-Anteile mit Strukturwarnungen,
        # Trend-Daten gegen 'Kriminalitätsexplosion'-Mythen.
        if claim_mentions_eu_crime_cached(claim):
            tasks.append(cached("Eurostat Crime + DACH PKS", search_eu_crime, analysis))
            queried_names.append("Eurostat Crime + DACH PKS")
        # Energy-Charts (Fraunhofer ISE) + APG — Stromproduktion +
        # Handel DACH gegen die häufigsten Energie-Boulevard-Mythen
        # (DE-Atomstrom-Mythos, EE-Anteil "nur 10 %", Dunkelflaute).
        if claim_mentions_energy_charts_cached(claim):
            tasks.append(cached("Energy-Charts", search_energy_charts, analysis))
            queried_names.append("Energy-Charts (Fraunhofer) + APG")
        # MedienTransparenz (RTR/KommAustria) — Inseraten-Volumen der
        # öffentlichen Hand + Top-Empfänger + Inseratenaffäre Kurz.
        if claim_mentions_medientransparenz_cached(claim):
            tasks.append(cached("MedienTransparenz", search_medientransparenz, analysis))
            queried_names.append("MedienTransparenz (RTR/KommAustria)")
        # RKI SurvStat — Surveillance-Eckwerte gegen Migration-bedingte
        # Krankheits-Mythen (Masern, TB) + Atemwegsinfekt-Wellen.
        if claim_mentions_rki_surveillance_cached(claim):
            tasks.append(cached("RKI SurvStat", search_rki_surveillance, analysis))
            queried_names.append("RKI SurvStat")
        # Bildung — TIMSS, PIRLS, PISA, Lehrer-Bedarf-Statistik AT;
        # gegen Boulevard-Mythen "Bildungs-Krise", "Lehrermangel",
        # "jeder dritte Volksschüler kann nicht lesen".
        if claim_mentions_education_cached(claim):
            tasks.append(cached("Bildung DACH", search_education, analysis))
            queried_names.append("Bildung (TIMSS/PIRLS/PISA + Lehrer-Bedarf)")
        # VfGH + VwGH — österreichische Höchstgerichts-Schlüsselerkenntnisse
        # (Ehe für alle, Sterbehilfe, COVID-Verordnungen, Impfpflicht,
        # ORF-Beitrag, Asyl-Drittstaat, BP-Wahl-Aufhebung 2016).
        if claim_mentions_at_courts_cached(claim):
            tasks.append(cached("VfGH+VwGH", search_at_courts, analysis))
            queried_names.append("VfGH + VwGH Schlüsselerkenntnisse")
        # OECD Health — Lebenserwartung, Spitalsbetten, Gesundheits-
        # ausgaben DACH gegen Mythen "Gesundheitssystem kollabiert".
        if claim_mentions_oecd_health_cached(claim):
            tasks.append(cached("OECD Health", search_oecd_health, analysis))
            queried_names.append("OECD Health (DACH)")
        # Wohnen Österreich — OeNB-Wohnimmobilienpreis-Index +
        # EU-SILC-Wohnkostenbelastung gegen Mythen "Wohnen wird unleistbar".
        if claim_mentions_housing_cached(claim):
            tasks.append(cached("Wohnen AT", search_housing, analysis))
            queried_names.append("Wohnen Österreich (OeNB + EU-SILC)")
        # Verkehr Österreich — ÖBB-Pünktlichkeit + Verkehrs-CO2 +
        # KlimaTicket gegen Mythen "ÖBB unzuverlässig", "KlimaTicket
        # gescheitert", "Klimakleber sollen Lkw blockieren".
        if claim_mentions_transport_cached(claim):
            tasks.append(cached("Verkehr AT", search_transport, analysis))
            queried_names.append("Verkehr Österreich (ÖBB + UBA + KlimaTicket)")
        # DBnomics — Meta-Aggregator für 50k+ Wirtschafts-Zeitreihen von
        # ECB/IMF/OECD/BIS/Worldbank/FRED/OeNB/WIFO/CEPII/INSEE; ergänzt
        # bestehende AT/DE-Wirtschafts-Quellen mit globaler Coverage
        # (Hard-Skip bei rein AT/DE-Claims, dort sind dedizierte Quellen
        # zuständig).
        if claim_mentions_dbnomics_cached(claim):
            tasks.append(cached("DBnomics", search_dbnomics, analysis))
            queried_names.append("DBnomics")
        # OSV.dev — Open Source Vulnerabilities Aggregator (GitHub Advisory
        # + PyPA + RustSec + Maven + npm); CVE-Direct-Resolution + Package-
        # Vulnerability-Lookup für Tech/Cybersecurity-Claims. Schließt
        # NVD-CVSS-Lücke seit 04/2026 (65% OSS-CVEs ohne CVSS).
        if claim_mentions_osv_cached(claim):
            tasks.append(cached("OSV.dev", search_osv, analysis))
            queried_names.append("OSV.dev")
        # NIST NVD — US National Vulnerability Database, komplementär zu
        # OSV.dev. NVD liefert CVSS v3.1/v4.0-Severity-Scores + KEV-Status
        # (CISA Known Exploited Vulnerabilities), die OSV oft fehlen.
        # Beide Services dürfen parallel feuern — Reranker entscheidet.
        if claim_mentions_nvd_cached(claim):
            tasks.append(cached("NIST NVD", search_nvd, analysis))
            queried_names.append("NIST NVD")
        # MITRE ATT&CK — globaler Standard für Adversary-TTPs + APT-Gruppen-
        # Attribution (royalty-free Lizenz). Komplementär zu OSV/NVD:
        # OSV/NVD = Vulnerabilities, MITRE = Threat-Actors + Techniques.
        # Hard-Skip wenn nur CVE-Claim ohne APT/TTP-Bezug.
        if claim_mentions_mitre_cached(claim):
            tasks.append(cached("MITRE ATT&CK", search_mitre_attack, analysis))
            queried_names.append("MITRE ATT&CK")
        # AI Incident Database (AIID) — 3.500+ dokumentierte KI-Schadens-
        # fälle weltweit (Responsible AI Collaborative, OECD-anerkannt).
        # KI-Bias, autonomes Fahren, Gesichtserkennung-Fehler etc.
        if claim_mentions_aiid_cached(claim):
            tasks.append(cached("AIID", search_aiid, analysis))
            queried_names.append("AI Incident Database")
        # EDPB — European Data Protection Board (offizielle GDPR-Auslegung
        # für alle 27 EU-Staaten). 83+ verbindliche Guidelines.
        # Komplementär zu NOYB-Pack (Enforcement vs. Guidance).
        if claim_mentions_edpb_cached(claim):
            tasks.append(cached("EDPB", search_edpb, analysis))
            queried_names.append("EDPB")
        # DOAB — Directory of Open Access Books. 70k+ peer-reviewed OA-
        # Bücher von 600+ Verlagen, Schwerpunkt Geistes-/Sozialwissen-
        # schaften. Buch-/Monographie-Claims, OA-Verlage.
        if claim_mentions_doab_cached(claim):
            tasks.append(cached("DOAB", search_doab, analysis))
            queried_names.append("DOAB")
        # Getty Vocabularies (AAT/TGN/ULAN) — kunsthistorische
        # Terminologie, geographische Orte, Künstler-Namen (ODC-By 1.0).
        # Komplementär zu Wikidata bei Kunst/Geschichts-Claims.
        if claim_mentions_getty_cached(claim):
            tasks.append(cached("Getty Vocabularies", search_getty, analysis))
            queried_names.append("Getty Vocabularies")
        # WGI — World Bank Worldwide Governance Indicators (6 Dimensionen
        # Voice/Stability/Effectiveness/RegQuality/RoL/Corruption für 200+
        # Länder seit 1996). Komplementär zu Transparency CPI + worldbank.py
        # (Development-Indicators). Aggregat aus 35 Cross-Country-Quellen.
        if claim_mentions_wgi_cached(claim):
            tasks.append(cached("WGI", search_wgi, analysis))
            queried_names.append("WGI (World Bank Governance)")
        # IMF — World Economic Outlook + Financial Soundness Indicators.
        # Globale BIP/Inflation/Arbeitslosigkeit-Prognosen, Article-IV-
        # Reports. DBnomics-Fallback bei IMF-API-Fehlern (404 nach 2024
        # URN-Restructure).
        if claim_mentions_imf_cached(claim):
            tasks.append(cached("IMF", search_imf, analysis))
            queried_names.append("IMF (WEO + FSI)")
        # BIS — Bank for International Settlements. Cross-Border-Banking,
        # Property Prices international, Schuldverschreibungen, Policy
        # Rates. DBnomics-Aggregator-Pfad (BIS-direct gibt 406/500).
        if claim_mentions_bis_cached(claim):
            tasks.append(cached("BIS", search_bis, analysis))
            queried_names.append("BIS")
        # ILOSTAT — International Labour Organization Statistics. Globale
        # Arbeitslosigkeit, Working Poor, Kinderarbeit, Gender Pay Gap.
        # DBnomics-Pfad (ILO-direct zu träge); AT/DE-Hard-Skip mit
        # Vergleichs-Composite-Schutz.
        if claim_mentions_ilostat_cached(claim):
            tasks.append(cached("ILOSTAT", search_ilostat, analysis))
            queried_names.append("ILOSTAT")
        # IRENA — International Renewable Energy Agency. Solar/Wind/Hydro/
        # Bio/Geo-Kapazität + Generation für 200+ Länder. PxWeb-API direkt.
        # Komplementär zu Energy-Charts (DACH-Strom-Mix) + EEA (EU-Emissionen).
        if claim_mentions_irena_cached(claim):
            tasks.append(cached("IRENA", search_irena, analysis))
            queried_names.append("IRENA")
        # UNECE Transport Statistics — 56 UNECE-Länder, Schiene/Straße/
        # Binnenwasser/Tram-Metro. Komplementär zu transport_at.py (AT) +
        # ITF (OECD). PxWeb-API direkt.
        if claim_mentions_unece_cached(claim):
            tasks.append(cached("UNECE", search_unece, analysis))
            queried_names.append("UNECE")
        # OpenStreetMap Nominatim — globales Gazetteer. Verifikation von
        # Ortsnamen/Koordinaten/Adressen (ODbL). Rate-Limit 1 req/s,
        # 24h-Cache obligatorisch. Komplementär zu Wikidata (Wikidata =
        # Personen, Nominatim = Orte).
        if claim_mentions_nominatim_cached(claim):
            tasks.append(cached("OSM Nominatim", search_nominatim, analysis))
            queried_names.append("OSM Nominatim")
        # Mozilla HTTP Observatory — Web-Security-Header-Audit (CSP/HSTS/
        # X-Frame etc.). Verifiziert Tech-Claims über konkrete Domains
        # (z.B. "Domain X hat keine HSTS").
        if claim_mentions_observatory_cached(claim):
            tasks.append(cached("Mozilla Observatory", search_observatory, analysis))
            queried_names.append("Mozilla Observatory")
        # DeFiLlama — DeFi/Crypto-TVL-Aggregator. 350+ Chains, 5000+
        # Protokolle. Niche-Use-Case für Crypto-Marktdaten (MIT-Lizenz).
        if claim_mentions_defillama_cached(claim):
            tasks.append(cached("DeFiLlama", search_defillama, analysis))
            queried_names.append("DeFiLlama")
        # OECD SDMX Multi-Domain — TALIS (Lehrer), SOCX (Sozialausgaben),
        # Family Database, Affordable Housing, PIAAC (Erwachsenenbildung).
        # Komplementär zu oecd.py (Health/Wirtschaft) mit Hard-Skip-Schutz
        # gegen Doppel-Trigger. Boundary: Dataflow-IDs zur Initial-
        # Deploy-Zeit nicht 100% verifizierbar (OECD Data Explorer
        # Restructure 2026 möglich) — Service degradiert sauber (404→[]).
        if claim_mentions_oecd_sdmx_cached(claim):
            tasks.append(cached("OECD SDMX", search_oecd_sdmx, analysis))
            queried_names.append("OECD SDMX (TALIS+SOCX+Family+Housing+PIAAC)")
        # ─── Phase 1 (Welle D + B-Top-5, 2026-05-18) ─────────────────────
        # Welle D — Stack-Erweiterungen (7):
        # GeoSphere SPARTACUS (1km AT-Klima-Grid)
        if claim_mentions_spartacus_cached(claim):
            tasks.append(cached("GeoSphere SPARTACUS", search_spartacus, analysis))
            queried_names.append("GeoSphere SPARTACUS")
        # UBA Österreich (AT-Treibhausgas-Bilanz nach Sektor)
        if claim_mentions_uba_cached(claim):
            tasks.append(cached("UBA Österreich", search_uba_klima, analysis))
            queried_names.append("UBA Österreich")
        # OeNB SDMX (via ECB MFI-Reporting für AT-Banken-Statistik)
        if claim_mentions_oenb_sdmx_cached(claim):
            tasks.append(cached("OeNB SDMX", search_oenb_sdmx, analysis))
            queried_names.append("OeNB SDMX")
        # WITS World Bank (Zoll-Tarife + Handelsabkommen)
        if claim_mentions_wits_cached(claim):
            tasks.append(cached("WITS", search_wits, analysis))
            queried_names.append("WITS (World Bank Tariffs)")
        # Copernicus CAMS (Atmosphäre/Luftqualität-Modell, Pack+Live)
        if claim_mentions_cams_cached(claim):
            tasks.append(cached("Copernicus CAMS", search_cams, analysis))
            queried_names.append("Copernicus CAMS")
        # ECMWF ERA5 (Klima-Reanalyse, Pack+Live)
        if claim_mentions_era5_cached(claim):
            tasks.append(cached("ECMWF ERA5", search_era5, analysis))
            queried_names.append("ECMWF ERA5")
        # CEPII BACI (bilateraler Handel via DBnomics)
        if claim_mentions_cepii_cached(claim):
            tasks.append(cached("CEPII BACI", search_cepii, analysis))
            queried_names.append("CEPII BACI")
        # Welle B Top-5 — Live-APIs mit Token (5):
        # UCDP Uppsala (Konflikt-Events, CC-BY 4.0, Token optional)
        if claim_mentions_ucdp_cached(claim):
            tasks.append(cached("UCDP", search_ucdp, analysis))
            queried_names.append("UCDP")
        # UNESCO UIS (SDG-4 Bildungs-Indikatoren global)
        if claim_mentions_unesco_uis_cached(claim):
            tasks.append(cached("UNESCO UIS", search_unesco_uis, analysis))
            queried_names.append("UNESCO UIS")
        # openFDA (FDA Drug-Labels + FAERS + Recalls)
        if claim_mentions_openfda_cached(claim):
            tasks.append(cached("openFDA", search_openfda, analysis))
            queried_names.append("openFDA")
        # IUCN Red List (Spezies-Gefährdungsstatus, Fallback bei Cloudflare-Block)
        if claim_mentions_iucn_cached(claim):
            tasks.append(cached("IUCN Red List", search_iucn, analysis))
            queried_names.append("IUCN Red List")
        # Europeana (50M EU-Kulturerbe-Objekte, AT-Institutionen)
        if claim_mentions_europeana_cached(claim):
            tasks.append(cached("Europeana", search_europeana, analysis))
            queried_names.append("Europeana")
        # ─── Welle B Rest (2026-05-18, ohne ECDC) ─────────────────────────
        # FRED (Federal Reserve St. Louis) — 800k+ US-Wirtschafts-Zeitreihen,
        # CSV-Fallback ohne Key + Live mit FRED_API_KEY
        if claim_mentions_fred_cached(claim):
            tasks.append(cached("FRED", search_fred, analysis))
            queried_names.append("FRED")
        # NOAA NCEI Climate Data Online — Globale Wetter-/Klima-Daten
        if claim_mentions_noaa_cached(claim):
            tasks.append(cached("NOAA", search_noaa, analysis))
            queried_names.append("NOAA")
        # GeoNames — 11M+ geographische Namen + PLZ + Wikipedia-Verknüpfung
        # (komplementär zu OSM Nominatim, beide dürfen parallel feuern)
        if claim_mentions_geonames_cached(claim):
            tasks.append(cached("GeoNames", search_geonames, analysis))
            queried_names.append("GeoNames")
        # USPSTF — US Preventive Services Task Force Grade-A/B/C/D-Empfehlungen
        if claim_mentions_uspstf_cached(claim):
            tasks.append(cached("USPSTF", search_uspstf, analysis))
            queried_names.append("USPSTF")
        # DPLA — Digital Public Library of America (50M US-Kulturerbe-Items)
        if claim_mentions_dpla_cached(claim):
            tasks.append(cached("DPLA", search_dpla, analysis))
            queried_names.append("DPLA")
        # CITES Species+ — Internationaler Artenhandel (komplementär zu IUCN)
        if claim_mentions_cites_cached(claim):
            tasks.append(cached("CITES Species+", search_cites, analysis))
            queried_names.append("CITES Species+")
        # AHRQ EPC — US Evidence-based Practice Center Reports (PubMed-Filter)
        if claim_mentions_ahrq_cached(claim):
            tasks.append(cached("AHRQ", search_ahrq, analysis))
            queried_names.append("AHRQ")
        # UNESCO World Heritage — 1.200+ Welterbe-Stätten weltweit
        if claim_mentions_world_heritage_cached(claim):
            tasks.append(cached("UNESCO World Heritage", search_world_heritage, analysis))
            queried_names.append("UNESCO World Heritage")
        # ─── Welle C — 17 Bulk/Pack-Services (2026-05-18) ─────────────────
        if claim_mentions_wcag22_cached(claim):
            tasks.append(cached("WCAG 2.2", search_wcag22, analysis))
            queried_names.append("WCAG 2.2")
        if claim_mentions_gcb_cached(claim):
            tasks.append(cached("Global Carbon Budget", search_global_carbon_budget, analysis))
            queried_names.append("Global Carbon Budget")
        if claim_mentions_edgar_cached(claim):
            tasks.append(cached("EDGAR JRC", search_edgar, analysis))
            queried_names.append("EDGAR JRC")
        if claim_mentions_polity5_cached(claim):
            tasks.append(cached("Polity 5", search_polity5, analysis))
            queried_names.append("Polity 5")
        if claim_mentions_bti_cached(claim):
            tasks.append(cached("BTI", search_bti, analysis))
            queried_names.append("BTI")
        if claim_mentions_wjp_cached(claim):
            tasks.append(cached("WJP Rule of Law", search_wjp_rol, analysis))
            queried_names.append("WJP Rule of Law")
        if claim_mentions_constitute_cached(claim):
            tasks.append(cached("Constitute", search_constitute, analysis))
            queried_names.append("Constitute Project")
        if claim_mentions_parlgov_cached(claim):
            tasks.append(cached("ParlGov", search_parlgov, analysis))
            queried_names.append("ParlGov")
        if claim_mentions_wid_cached(claim):
            tasks.append(cached("WID.world", search_wid, analysis))
            queried_names.append("WID.world")
        if claim_mentions_eba_cached(claim):
            tasks.append(cached("EBA Risk Dashboard", search_eba, analysis))
            queried_names.append("EBA Risk Dashboard")
        if claim_mentions_nber_cached(claim):
            tasks.append(cached("NBER", search_nber, analysis))
            queried_names.append("NBER")
        if claim_mentions_webaim_cached(claim):
            tasks.append(cached("WebAIM Million", search_webaim, analysis))
            queried_names.append("WebAIM Million")
        if claim_mentions_espon_cached(claim):
            tasks.append(cached("ESPON", search_espon, analysis))
            queried_names.append("ESPON")
        if claim_mentions_arda_cached(claim):
            tasks.append(cached("ARDA", search_arda, analysis))
            queried_names.append("ARDA")
        if claim_mentions_cara_cached(claim):
            tasks.append(cached("CARA", search_cara, analysis))
            queried_names.append("CARA")
        if claim_mentions_oeaw_cached(claim):
            tasks.append(cached("ÖAW EPUB", search_oeaw_epub, analysis))
            queried_names.append("ÖAW EPUB.OEAW")
        if claim_mentions_idmc_cached(claim):
            tasks.append(cached("IDMC", search_idmc, analysis))
            queried_names.append("IDMC")
        # ERIC — Education Resources Information Center (US IES);
        # 1,6 Mio. Bildungs-Forschungs-Records seit 1966, peer-reviewed-
        # Filter, für „Studienlage zu X"-Bildungs-Claims. Komplementär
        # zu Hattie-Pack + EEF + Bildung-DACH-Pack.
        if claim_mentions_eric_cached(claim):
            tasks.append(cached("ERIC", search_eric, analysis))
            queried_names.append("ERIC")
        # FAOSTAT — UN Food and Agriculture Organization Statistik;
        # 245+ Länder, 60+ Jahre Zeitreihen (Crops/Food-Balance/Pesticides/
        # Emissions/Trade). Globaler Komplement zu AT-AMA + Grüner Bericht.
        if claim_mentions_faostat_cached(claim):
            tasks.append(cached("FAOSTAT", search_faostat, analysis))
            queried_names.append("FAOSTAT")
        # Esoterik / Pseudowissenschaft — kuratierte Skeptiker-Konsens-
        # Daten (GWUP, Cochrane, NHMRC, BfArM) für Themen, zu denen
        # mainstream-DBs entweder nichts oder thematisch unrelevante
        # Studien liefern (Heilsteine, Aura, Reinkarnation, Bioresonanz,
        # Astrologie, Chakren, Wünschelrute u.a.).
        if claim_mentions_esoterik_cached(claim):
            tasks.append(cached("Esoterik-Faktencheck", search_esoterik, analysis))
            queried_names.append("Esoterik-Faktencheck (GWUP + Cochrane + Skeptiker-Konsens)")
        # Geschichts-Faktencheck — kuratierte historische Konsens-Daten
        # (DÖW + USHMM + bpb + Bundesarchiv + Stiftung Berliner Mauer +
        # NIST + NASA) für Themen, zu denen mainstream-Wissenschafts-DBs
        # nichts liefern (Geschichts-Forschung ist in PubMed/Cochrane
        # nicht indiziert, Semantic Scholar findet zu DACH-spezifischen
        # Mythen oft nichts direkt Passendes). 18 Topics: NS-Mythen,
        # 20.-Jh.-Klassiker, aktuelle Geschichts-Mythen, Verschwörungs-
        # Geschichte (Mondlandung, 9/11, AIDS-CIA), sehr alte Mythen
        # (Wikinger-Hörner, Mittelalter-Erde-flach).
        if claim_mentions_geschichte_cached(claim):
            tasks.append(cached("Geschichts-Faktencheck", search_geschichte, analysis))
            queried_names.append("Geschichts-Faktencheck (DÖW + USHMM + bpb + Konsens)")
        # Verschwörungstheorien-Faktencheck — kuratierte Konsens-Daten
        # zu zeitgenössischen Verschwörungs-Narrativen mit klaren behörd-
        # lichen oder akademischen Konsens-Quellen (BVerfG, Verfassungs-
        # schutz AT/DE, ADL, IKG Wien, DÖW, IHRA Working Definition).
        # Methodische Disziplin: Wir bewerten spezifische faktische
        # Aussagen, machen keine eigenen Einstufungen, bewerten keine
        # Personen oder Bewegungen pauschal. Probe-Pack startet mit
        # 2 Topics (Reichsbürger/BRD-GmbH, Soros-EU-Steuerung).
        if claim_mentions_verschwoerungen_cached(claim):
            tasks.append(cached("Verschwoerungen-Faktencheck", search_verschwoerungen, analysis))
            queried_names.append("Verschwoerungen-Faktencheck (BVerfG + Verfassungsschutz + ADL/IKG/DÖW + IHRA)")
        # Tech-/KI-Faktencheck — kuratierte Konsens-Daten zu klassischen
        # Tech-/KI-Mythen (KI-Bewusstsein, Bitcoin-Anonymitaet, Quanten-
        # computer-Verschluesselung, Anonymisierung, VPN, Apple/Android).
        # 6 Topics; ergaenzt Wissenschafts-DBs (PubMed/SemanticScholar/
        # OpenAlex), die schon ~95 % der Tech-Mythen abdecken — Pack ist
        # vor allem Robustheits- und Konsistenz-Anker.
        if claim_mentions_tech_ki_cached(claim):
            tasks.append(cached("Tech-/KI-Faktencheck", search_tech_ki, analysis))
            queried_names.append("Tech-/KI-Faktencheck (NIST + EFF + ACM + Tech-Konsens)")
        # Gesundheits-Autoritaeten (NIH + CDC + BfR + WHO IARC) — Konsens-
        # Anker fuer klassische Gesundheits-/Lebensmittel-Mythen
        # (Impf-Autismus, Fluorid, Cannabis, rotes Fleisch, Acrylamid,
        # Mikroplastik, Glyphosat, Aspartam, BPA, Vitamin-Supplemente).
        # 10 Topics; bei Bewertungs-Uneinigkeit (Glyphosat, Aspartam) wird
        # die Uneinigkeit selbst als Faktum geliefert.
        if claim_mentions_gesundheits_autoritaeten_cached(claim):
            tasks.append(cached("Gesundheits-Autoritaeten",
                                search_gesundheits_autoritaeten, analysis))
            queried_names.append("Gesundheits-Autoritäten (NIH + CDC + BfR + WHO IARC)")
        # DESTATIS — Statistisches Bundesamt Deutschland — DE-Baseline
        # Indikatoren (Bevoelkerung, Inflation, Arbeitslos, Geburten,
        # BIP, Lebenserwartung). 6 Topics. Komplementaer zu Eurostat
        # (EU-Aggregate) und dach_factbook (Debatten-Topics).
        if claim_mentions_destatis_cached(claim):
            tasks.append(cached("DESTATIS", search_destatis, analysis))
            queried_names.append("DESTATIS — Statistisches Bundesamt Deutschland")
        # Tier-/Natur-Mythen-Pack (Goldfisch-Gedaechtnis, Stier-Rot,
        # Fledermaus-blind, Hund-s/w, Spinnen-im-Schlaf, Lemming-Suizid,
        # Hai-Angriffe, Eskimo-Schnee, Strauss-Sand, Elefant-Maus).
        # 10 Topics aus klassischer Tier-/Natur-Halbwahrheit-Repertoire.
        if claim_mentions_tier_natur_cached(claim):
            tasks.append(cached("Tier-/Natur-Mythen", search_tier_natur, analysis))
            queried_names.append("Tier-/Natur-Mythen (Smithsonian + AMNH + Britannica + Snopes)")
        # Ernaehrungs-Mythen-Pack — populaere Lebensmittel-Halbwahrheiten
        # (5-Sek-Regel, Spinat-Eisen, Eier-Cholesterin, Detox, Mikrowelle,
        # brauner Zucker, Bio-Pestizide, Kaffee-Dehydration, Milch-Schleim,
        # Karotten-Sehkraft). 10 Topics. Komplementaer zu
        # gesundheits_autoritaeten (BfR/CDC-spezifische Stoff-Risiken).
        if claim_mentions_ernaehrung_cached(claim):
            tasks.append(cached("Ernährungs-Mythen", search_ernaehrung, analysis))
            queried_names.append("Ernährungs-Mythen (DGE + Cochrane + Mayo + Harvard Chan + NHS + EFSA)")
        # Recht/Rechtsmythen-Pack — populaere rechtliche Halbwahrheiten in
        # DACH (Notwehr, Mietrecht-Schimmel, Schoenheitsreparaturen,
        # Probezeit, Screenshot-Recht, Hausrecht, Erbrecht-Pflichtteil,
        # Pause-Bezahlung, Kuendigungsschutz-Kleinbetrieb, Hund-Haftung).
        # 10 Topics. Pack ersetzt KEINE anwaltliche Beratung.
        if claim_mentions_recht_cached(claim):
            tasks.append(cached("Recht/Rechtsmythen", search_recht, analysis))
            queried_names.append("Recht/Rechtsmythen (RIS + BGBl + BGH/OGH + AK + Verbraucherzentrale)")
        # Energie-/Klima-Politik-Pack — populaere Energie- + Klimaschutz-
        # politische Halbwahrheiten (Atomkraft-CO2, China-Whataboutism,
        # E-Auto-Lifecycle, Waermepumpen-Frost, Solar-Recycling,
        # Windkraft-Voegel, Versorgungssicherheit-Erneuerbare, Diesel-
        # Skandal). 8 Topics. Quellen: IPCC + IEA + Fraunhofer + UBA + JRC.
        if claim_mentions_energie_klima_cached(claim):
            tasks.append(cached("Energie/Klima-Politik", search_energie_klima, analysis))
            queried_names.append("Energie/Klima-Politik (IPCC + IEA + Fraunhofer + UBA + JRC + EEA)")
        # Migrations-Pack — methodische Disziplin: behoerdliche Einstufungen
        # zitieren, NICHT eigene Wertungen; bei PKS Methodik-Caveats; bei
        # MIXED-Bewertungen Differenzierung explizit. 6 Topics:
        # demographic_replacement (BfV+bpb), migration_kriminalitaet
        # (PKS-Caveats), sozialmagnet_asyl (IAB-BAMF-SOEP), abschiebungen
        # (BAMF-Statistik), integration_gescheitert (IAB+OECD), asyl_arbeit
        # (§ 61 AsylG).
        if claim_mentions_migration_cached(claim):
            tasks.append(cached("Migrations-Konsens", search_migration, analysis))
            queried_names.append("Migrations-Konsens (BfV + bpb + IAB + DIW + OECD + BKA + Mediendienst)")
        # Geographie-/Reise-Mythen — populaere geo-Halbwahrheiten
        # (Bermudadreieck, Chinesische-Mauer-Mond, Everest-hoechster,
        # Toilette-Coriolis, Sahara-groesste-Wueste, Australien-giftigste-
        # Tiere, Vatikan-kleinster-Staat). 7 Topics. Politisch unauffaellig,
        # primaer unterhaltsam-bildend.
        if claim_mentions_geographie_cached(claim):
            tasks.append(cached("Geographie-Mythen", search_geographie, analysis))
            queried_names.append("Geographie-/Reise-Mythen (NASA + Lloyd's + USCG + NatGeo + CIA Factbook + UNESCO)")
        # Eurobarometer — kuratierte Eckwerte zu EU-Buerger-Einstellungen
        # (EU-Vertrauen, Top-Themen, Klimawandel-Einstellung, Demokratie-
        # Zufriedenheit, EU-Mitgliedschaft, Einwanderungs-Einstellung).
        # 6 Topics. Pack feuerte bei Aussagen mit 'die Buerger / die
        # Mehrheit der Europaeer wollen X'.
        if claim_mentions_eurobarometer_cached(claim):
            tasks.append(cached("Eurobarometer", search_eurobarometer, analysis))
            queried_names.append("Eurobarometer (Europäische Kommission + EP)")
        # Geld/Finanzen-Mythen-Pack — populaere Finanz-Halbwahrheiten
        # (Aktien-Gluecksspiel, Inflation-geheim, Zinseszins, Riester,
        # kalte Progression, Krypto-Pyramide, Negativzins). 7 Topics.
        if claim_mentions_finanzen_cached(claim):
            tasks.append(cached("Finanzen-Mythen", search_finanzen, analysis))
            queried_names.append("Finanzen-Mythen (EZB + Bundesbank + DAI + Stiftung Warentest + BaFin)")
        # Bildungs-Mythen-Pack — paedagogische + neuro-didaktische
        # Halbwahrheiten (Lernstile, Mozart-Effekt, Hirn-Haelften,
        # Multitasking, 10%-Gehirn, frueh-lernen, Hattie). 7 Topics.
        # Hohe Lehrer-Relevanz fuer User-Profil (BORG Guntramsdorf).
        if claim_mentions_bildung_cached(claim):
            tasks.append(cached("Bildungs-Mythen", search_bildung, analysis))
            queried_names.append("Bildungs-Mythen (APA + Hattie + EEF + Pashler 2008 + Nielsen 2013 + OECD ECE)")
        # Internationale Quellen — Pew + WMO + IMF + WTO. Static-Aggregate
        # fuer globale (nicht-EU-zentrierte) Perspektive. 4 Topics:
        # Demokratie-Zufriedenheit weltweit, Klimazustand, Welt-Wirtschaft,
        # Welthandel.
        if claim_mentions_internationale_quellen_cached(claim):
            tasks.append(cached("Internationale Quellen",
                                search_internationale_quellen, analysis))
            queried_names.append("Internationale Quellen (Pew + WMO + IMF + WTO)")
        # Sport/Fitness-Mythen-Pack — Trainings- und Fitness-Halbwahrheiten
        # (spot-fat-reduction, muscle-confusion, knuckle-cracking, no-pain-
        # no-gain, lactic-acid, women-bulky, stretching-injury, fat-burning-
        # zone, abs-kitchen, high-protein-kidneys). 10 Topics. ACSM/Cochrane/
        # AHA/ISSN/NSCA. Lehrer-Relevanz: Sport-Lehrer-Mythen + Fitness-
        # Trainer-Marketing.
        if claim_mentions_sport_fitness_cached(claim):
            tasks.append(cached("Sport/Fitness-Mythen", search_sport_fitness, analysis))
            queried_names.append("Sport-/Fitness-Mythen (ACSM + Cochrane + AHA + ISSN + NSCA)")
        # Kunst-/Kultur-Mythen-Pack (8 Topics: Pyramiden-Sklaven, Mozart-Armer-
        # Tod, Napoleon-Klein, Wikinger-Hörner, Kolumbus-Erde-Rund, Salem-
        # Hexen-Konsens, Great-Wall-China-Alter, Shakespeare-Autorenschaft).
        # Smithsonian / Harvard (Mark Lehner) / Folger Library / UNESCO /
        # Otto Erich Deutsch / Stephen Jay Gould / Univ. Virginia Salem-
        # Archive / James Shapiro Columbia. Lehrer-Relevanz: Geschichts-
        # Lehrplan AT/DE Schul-Mythen-Korrektur.
        if claim_mentions_kunst_kultur_cached(claim):
            tasks.append(cached("Kunst/Kultur-Mythen", search_kunst_kultur, analysis))
            queried_names.append("Kunst-/Kultur-Mythen (Smithsonian + Harvard + Folger + UNESCO)")
        # Geschichts-Mythen-2-Pack (8 Topics: Buddha-Hotei, Mittelalter-Dunkel,
        # Galileo-Folter, Newton-Apfel, Marie-Antoinette-Kuchen, Einstein-
        # Schulversager, Edison-Glühbirne, Napoleon-Sphinx-Nase). Komplemen-
        # tär zu geschichts_pack v1 (politisch-militärisch). Stanford SEP +
        # Britannica + Smithsonian + Royal Society + Princeton Einstein
        # Papers + Vatican Archives. Lehrer-Relevanz: Wissenschafts-
        # Geschichte + Geistes-Geschichte AT/DE Schul-Mythen-Korrektur.
        if claim_mentions_geschichts_mythen2_cached(claim):
            tasks.append(cached("Geschichts-Mythen-2", search_geschichts_mythen2, analysis))
            queried_names.append("Geschichts-Mythen-2 (Stanford SEP + Britannica + Smithsonian + Royal Society + Princeton)")
        # Reproduktions-Pack (8 Topics: Spermien-Lebensdauer, Fruchtbares-
        # Fenster, Eltern-Geschlecht-Vererbung, Pille-Gewicht, Vasektomie-
        # Libido, Menstruations-Synchronisation, Stillen-Verhuetung,
        # Wechseljahre-Alter). Quellen: Wilcox NEJM 1995, Cochrane (Gallo
        # 2014), ACOG, AUA Vasectomy Guideline, NAMS STRAW+10, NIH NICHD,
        # WHO LAM, Bellagio Consensus 1988. Lehrer-Relevanz: Sexualkunde-
        # Lehrplan AT/DE + Erwachsenen-Aufklärung. Politisch unauffällig
        # (rein medizinisch-statistisch).
        if claim_mentions_reproduktion_cached(claim):
            tasks.append(cached("Reproduktions-Konsens", search_reproduktion, analysis))
            queried_names.append("Reproduktions-Medizin-Konsens (NEJM + Cochrane + ACOG + AUA + NAMS + NIH + WHO)")
        # Onkologie-Pack (10 Topics: Mikrowelle-Krebs, Zucker-füttert-Krebs,
        # Säure-Basen-Diät, Aprikosenkerne-Laetril, Alkalisches-Wasser,
        # Deo-Brustkrebs, BH-Brustkrebs, Misteltherapie, Hochdosis-Vit-C,
        # Übertherapie-Konsens). Quellen: NCI PDQ, DKFZ, Cancer Research UK,
        # ACS, AICR/WCRF, Cochrane (Horneber 2008, Milazzo 2015), Mayo
        # Clinic RCTs Creagan 1979 + Moertel 1985, Chen 2014, Mirick 2002,
        # Ahn 2014 NEJM, Welch 'Overdiagnosed', USPSTF, IQWiG. Hoher
        # Schaden-Reduktions-Wert wegen Therapie-Verweigerungs-Risiko.
        if claim_mentions_onkologie_cached(claim):
            tasks.append(cached("Onkologie-Konsens", search_onkologie, analysis))
            queried_names.append("Onkologie-Konsens (NCI + DKFZ + Cochrane + Cancer Research UK + USPSTF + IARC)")
        # Mental-Health-Pack (10 Topics: Depression-Charakterschwäche,
        # Antidepressiva-Abhängigkeit, Psychotherapie-Wirkung, Werther/
        # Papageno-Suizidberichterstattung, Borderline-Klischee, ADHS-
        # Überdiagnose, Psychopharmaka-Persönlichkeit, Freud-Trauminter-
        # pretation, Suizid-Ankündigung, Essstörung-Willens). Quellen:
        # DGPPN S3-Leitlinien, NIMH, Cochrane Common Mental Disorders
        # Group, APA DSM-5-TR, NICE Guidelines, Niederkrotenthaler,
        # Faraone World Federation of ADHD, Bulik Lancet Psychiatry GWAS.
        # Hoher Stigma-Reduktions-Wert + Lehrer-Relevanz Schul-/
        # Erziehungs-Kontext.
        if claim_mentions_mental_health_cached(claim):
            tasks.append(cached("Mental-Health-Konsens", search_mental_health, analysis))
            queried_names.append("Mental-Health-Konsens (DGPPN + NIMH + Cochrane + APA + NICE + WHO)")
        # Substanzen-Pack (10 Topics: Cannabis-Hirn-Adoleszenz, Mikrodosing-
        # LSD/Psilocybin, Energy-Drinks-Herz, Alkohol-Rotwein-Herz, Vape-
        # Sicherheit, Kratom-Natürlich-Mythos, Drogen-Test-Filter, CBD-
        # Wundermittel, Cannabis-Legalisierung-Konsum, Detox-Drogen).
        # Quellen: NIDA, EMCDDA, EFSA, WHO, Cochrane, FDA, CDC, AHA,
        # AAP, NCCIH, BfR, RKI, NICE, peer-reviewed Studien (Meier PNAS,
        # Szigeti eLife, Lancet GBD 2018, Sevigny 2024 Meta).
        if claim_mentions_substanzen_cached(claim):
            tasks.append(cached("Substanzen-Konsens", search_substanzen, analysis))
            queried_names.append("Substanzen-Konsens (NIDA + EMCDDA + EFSA + WHO + Cochrane + FDA)")
        # Digital-Familie-Pack (10 Topics: Bildschirmzeit-Hirnentwicklung,
        # TikTok-Algorithmus, Smartphone-Brain-Drain, Kinderschutz-Filter,
        # Online-Spiele-Aggression, iGen-Depression, Cyberbullying,
        # Social-Media-Addiction, Lese-Apps-vs-Vorlesen, Smartphone-Alter).
        # Quellen: AAP, APA, Orben Oxford, ABCD Study NIH, EU Kids Online,
        # Common Sense Media, BzKJ, Hattie, EEF, Cochrane, NICE.
        # Hohe Lehrer-/Eltern-Relevanz fuer Erziehungs-Kontext.
        if claim_mentions_digital_familie_cached(claim):
            tasks.append(cached("Digital-Familie-Konsens", search_digital_familie, analysis))
            queried_names.append("Digital-Familie-Konsens (AAP + APA + Orben Oxford + ABCD Study + EU Kids Online + BzKJ)")
        # Geldanlage-Pack (10 Topics: Krypto-Promi-Endorsement, Day-Trading-
        # Erfolg, Garantierte-Rendite, Forex-Plattform, MLM/Pyramidensystem,
        # Gold-Inflations-Schutz, 24%-Compound-Interest, Versicherung-Anlage,
        # FOMO-Marketing, Bitcoin-Safe-Haven). Quellen: BaFin, FCA, SEC,
        # ESMA, FMA, EZB, IMF, Chainalysis, FTC, Stiftung Warentest, BdV,
        # Finanztip, DAI, Vanguard, Dalbar QAIB. Hoher Schaden-Reduktions-
        # Wert wegen Lebensersparnisse-Risiko bei Anlage-Betrug.
        if claim_mentions_geldanlage_cached(claim):
            tasks.append(cached("Geldanlage-Konsens", search_geldanlage, analysis))
            queried_names.append("Geldanlage-Konsens (BaFin + FCA + SEC + ESMA + FMA + Stiftung Warentest)")
        # Alltags-Mythen-Pack (10 Topics: 8-Glaeser-Wasser, Lesen-im-Dunkeln,
        # 8-Stunden-Schlaf, Kalter-Boden-Cystitis, Linkshaender-Sterblich-
        # keit, Kaffee-Dehydrierung, Nasse-Haare-Erkaeltung, Gehirn-10-
        # Prozent, Vollmond, Wund-Jod). Klassiker mit höchster Verbreitungs-
        # Quote im Alltag. Quellen: NHS, AAO, AASM, Mayo Clinic, NIH,
        # Cochrane, CDC, RKI, NICE.
        if claim_mentions_alltags_mythen_cached(claim):
            tasks.append(cached("Alltags-Mythen-Konsens", search_alltags_mythen, analysis))
            queried_names.append("Alltags-Mythen-Konsens (NHS + AAO + AASM + Mayo Clinic + NIH + Cochrane + RKI)")
        # Verkehrssicherheit-Pack (10 Topics: Tempo-30, Helmpflicht, Kinder-
        # sitz, Tagfahrlicht, Promille, Hands-free, Rote-Ampel, Müdigkeits-
        # Fahren, Bremsweg-Quadratisch, Winterreifen). Quellen: WHO Speed
        # Management, OECD-IRTAD, BASt, ADAC, ÖAMTC, KFV, IIHS, NHTSA,
        # Cochrane, ECE R129. Hohe Lebensalltag-Relevanz für Verkehrs-
        # Teilnehmer:innen.
        if claim_mentions_verkehrssicherheit_cached(claim):
            tasks.append(cached("Verkehrssicherheit-Konsens", search_verkehrssicherheit, analysis))
            queried_names.append("Verkehrssicherheit-Konsens (WHO + OECD-IRTAD + BASt + ADAC + KFV + IIHS + NHTSA)")
        # Tierhaltung-Pack (10 Topics: Hund-Schokolade, Katze-Milch, Vegan-
        # Fütterung, Welpen-Schlaf, Wildschwein-Tollwut, BARF, Katzen-9-
        # Leben, Hund-Mensch-Alter, Katzen-Drehreflex, Pferdefleisch).
        # Quellen: ÖTK, Bundestierärztekammer, WSAVA, AAFCO, FAO, EFSA,
        # ASPCA, AVMA, FLI, peer-reviewed Studien.
        if claim_mentions_tierhaltung_cached(claim):
            tasks.append(cached("Tierhaltung-Konsens", search_tierhaltung, analysis))
            queried_names.append("Tierhaltung-Konsens (ÖTK + Bundestierärztekammer + WSAVA + AAFCO + FAO + EFSA + ASPCA)")
        # Cybersecurity-Pack (10 Topics: Passwort-Wechsel, Mac-Viren, VPN-
        # Anonymität, Public-Wifi, Cookie-Banner, Inkognito-Modus, 2FA,
        # Passwort-Manager, Phishing-Erkennung, Linux-Antivirus). Quellen:
        # NIST 800-63B, BSI, ENISA, EFF, Mozilla, NCSC, Microsoft, Google.
        if claim_mentions_cybersecurity_cached(claim):
            tasks.append(cached("Cybersecurity-Konsens", search_cybersecurity, analysis))
            queried_names.append("Cybersecurity-Konsens (NIST + BSI + ENISA + EFF + Mozilla + NCSC)")
        # Lebensmittel-Pack (10 Topics: Spinat-Aufwärmen, Pilze-Aufwärmen,
        # Kartoffel-Solanin, Mikrowelle-Ei-Explosion, Honig-Baby, Eier-
        # Lagerung, MHD-vs-Verbrauchsdatum, Würstchen-Erstickung, Kühl-
        # ketten-Unterbrechung, Auftauen-Zimmertemperatur). Quellen: BfR,
        # EFSA, FDA, RKI, AAP, ÖLMB, BLE, DGE, USDA. Komplementär zum
        # ernaehrungs_pack.
        if claim_mentions_lebensmittel_cached(claim):
            tasks.append(cached("Lebensmittel-Konsens", search_lebensmittel, analysis))
            queried_names.append("Lebensmittel-Sicherheit-Konsens (BfR + EFSA + FDA + RKI + AAP + ÖLMB)")
        # Gleichstellung-Pack (10 Topics: Gender Pay Gap, Frauenquote-
        # Wirksamkeit, MINT-Frauen-Anteil, Femizide AT/DE, sexualisierte
        # Gewalt Dunkelziffer, Gender Care Gap, Frauen in Politik,
        # Sexismus-Erfahrungen, Vereinbarkeit Familie/Beruf, EIGE Gender
        # Equality Index 2024). Quellen: EIGE, Eurostat, OECD, FRA,
        # BMI/BKA, Statistik Austria, DESTATIS, IPU, peer-reviewed
        # Studien (Steele 1995, Spencer 1999, Stoet 2018, Kleven 2019).
        if claim_mentions_gleichstellung_cached(claim):
            tasks.append(cached("Gleichstellung-Konsens", search_gleichstellung, analysis))
            queried_names.append("Gleichstellung-Konsens (EIGE + Eurostat + OECD + FRA + BMI/BKA + Statistik Austria + DESTATIS + UN Women)")
        # Religionsgemeinschaften-Pack (14 Topics: Christen-Aussterben,
        # Islam-Mehrheit-Radikal, Sharia-Imminent, Antisemitismus-
        # Verschwörung, Buddhismus-Friedlich, Hinduismus-Kasten,
        # Vatikan-Vermögen, Kirchensteuer-Kirchenbeitrag, Scientology-
        # Sekten-Status, Zeugen-Jehovas-Blut, Destruktive-Kulte,
        # Religion-Gewalt, Kirchen-Pädophilie, Religionsunterricht).
        # Quellen: Pew Research, BfV/Verfassungsschutz, ADL, IHRA,
        # RAND, UCDP, OHCHR, Sektenstellen DACH, MHG-Studie 2018,
        # John-Jay-Report, Klasnic-Kommission AT, Vatikan-Finanzbericht.
        # Politisch sensibles Thema — Pack distanziert sich von
        # theologischen Wertungen, präsentiert nur empirische Lage.
        if claim_mentions_religionsgemeinschaften_cached(claim):
            tasks.append(cached("Religionsgemeinschaften-Konsens", search_religionsgemeinschaften, analysis))
            queried_names.append("Religionsgemeinschaften-Konsens (Pew + BfV + ADL + IHRA + RAND + UCDP + Vatikan-Finanzbericht + DESTATIS + Statistik Austria + Sektenstellen)")
        # Wirtschaftspolitik-Pack (13 Topics: Steuersenkung-Selbst-
        # finanzierung, Mindestlohn-Beschäftigung, Schuldenbremse-
        # Schwarze-Null, Geldmenge-Inflation, Migration-Sozialsystem,
        # EU-Netto-Zahler, Vermögenssteuer-Kapitalflucht, Privatisierung-
        # Bahn, Hartz-IV-Faulenzer, Inflation-Staat-Verursacher, Renten-
        # Zusammenbruch, Erbschaftssteuer-Mittelstand, DE-Steuern-Höchste).
        # Quellen: WIFO, IHS, DIW, IFO, IWF, EZB, OECD, Sachverständigenrat,
        # AK Wien, Bundesbank, IAB, BA-Statistik, DRV, DESTATIS, peer-
        # reviewed (Card/Krueger, Cengiz, Saez/Zucman, Blanchard, Felbermayr).
        # Politisch sensibles Thema — Pack distanziert sich von Partei-
        # Positionen, präsentiert nur empirische Studienlage.
        if claim_mentions_wirtschaftspolitik_cached(claim):
            tasks.append(cached("Wirtschaftspolitik-Konsens", search_wirtschaftspolitik, analysis))
            queried_names.append("Wirtschaftspolitik-Konsens (WIFO + IHS + DIW + IFO + IWF + EZB + OECD + Sachverständigenrat + AK Wien + Bundesbank + IAB + BA-Statistik + DRV + DESTATIS)")
        # Wohnen-Pack (14 Topics: Mietregulierung-Investitionseffekt,
        # Leerstand-Umverteilung, Sozialwohnungsbau, Frei-Markt-Mythos,
        # AirBnB-Wirkung, Migration-Mietpreis, Eigentumsquote DACH-EU,
        # Genossenschaftswohnen, Mietendeckel-Berlin-Bilanz, Wohnungs-
        # Mangel-DE, Wohngeld-Faulenzer, Spekulations-Preistreiber,
        # Wohnkosten-50-Prozent, Leerstandsabgabe-Wirkung). Quellen:
        # DESTATIS Zensus 2022, Statistik Austria, BMWSB, Wien-Wohnen,
        # DIW, IFO, Pestel, IW Köln, Eurostat, Empirica, GBV, BBSR,
        # peer-reviewed (Glaeser 2018, Hilber LSE, Diamond AER 2019).
        # Politisch sensibles Thema — Pack distanziert sich von Werte-
        # Fragen, präsentiert nur empirische Studienlage.
        if claim_mentions_wohnen_cached(claim):
            tasks.append(cached("Wohnen-Konsens", search_wohnen, analysis))
            queried_names.append("Wohnen-Konsens (DESTATIS Zensus 2022 + Statistik Austria + BMWSB + Wien-Wohnen + DIW + IFO + Pestel + IW Köln + Eurostat + Empirica + GBV + AK Wien)")
        # Arbeitsmarkt-Pack (14 Topics: Mindestlohn-Beschäftigung, 4-Tage-
        # Woche-Empirie, Homeoffice-Produktivität, Burnout-Prävalenz,
        # Fachkräftemangel-Empirie, Gewerkschafts-Lohneffekt, KI-Job-
        # Verdrängung, Migration-Arbeitsmarkt, Karenz-Lohnverlust,
        # Generation-Z-Arbeit, AMS-Quote-Realität, Gender-Pay-Gap,
        # Pflegekräftemangel, Scheinselbstständigkeit). Quellen: AMS, WIFO,
        # IHS, IAB, DESTATIS, Statistik Austria, AK Wien, DGB, OECD,
        # Eurostat, peer-reviewed (Card/Krueger 1994, Cengiz 2019 QJE,
        # Bloom Stanford, Lalive/Zweimüller QJE 2009, Acemoglu/Restrepo
        # 2024, Frey/Osborne, Dustmann/Frattini).
        # Politisch sensibles Thema — Pack distanziert sich von normativen
        # Wertungen, präsentiert nur empirische Studienlage.
        if claim_mentions_arbeitsmarkt_cached(claim):
            tasks.append(cached("Arbeitsmarkt-Konsens", search_arbeitsmarkt, analysis))
            queried_names.append("Arbeitsmarkt-Konsens (AMS + WIFO + IHS + IAB + DESTATIS + Statistik Austria + AK Wien + DGB + OECD + Eurostat)")
        # Mobilität-Pack (14 Topics: E-Auto-Reichweite, ÖBB-Pünktlichkeit,
        # Tempolimit-130, Klimaticket-Bilanz, SUV-Sicherheit, Wasserstoff-
        # PKW, ÖPNV-Ausbau, Diesel-Skandal-Kosten, Tempo-30-Wirkung,
        # Auto-Subventionen, Lkw-Maut, Bahn-Investition DACH, Park-Mythen,
        # Lade-Infrastruktur). Quellen: ADAC, ICCT, ÖBB, DB, UBA, Helmholtz,
        # BMK, IIHS, BASt, Fraunhofer ISE, Agora Verkehrswende, VDV, KCW,
        # FÖS, BAG, ASFINAG, BNetzA, EU AFIR, peer-reviewed Forschung.
        # Politisch sensibles Thema — Pack distanziert sich von Werte-
        # Fragen, präsentiert nur empirische Studienlage.
        if claim_mentions_mobilitaet_cached(claim):
            tasks.append(cached("Mobilität-Konsens", search_mobilitaet, analysis))
            queried_names.append("Mobilität-Konsens (ADAC + ICCT + ÖBB + DB + UBA + Helmholtz + BMK + IIHS + BASt + Fraunhofer ISE + Agora Verkehrswende + VDV + FÖS + BAG + ASFINAG + BNetzA + EU AFIR)")
        # Datenschutz-Pack (12 Topics: DSGVO-Bürokratie-Mythen, Cookie-
        # Banner-Wirkung, Vorratsdatenspeicherung-Stand, Snowden-NSA-
        # Faktoide, Massenüberwachung AT, Pegasus-Spyware, Klarnamen-
        # Pflicht, Anonymität-im-Netz-Recht, Bestandsdaten-Auskunft,
        # Bundestrojaner AT, Smartmeter-Datenschutz, Browser-Finger-
        # printing). Quellen: EuGH, BVerfG, AT-VfGH, Datenschutz-Behörde
        # AT, Bitkom, NOYB, LfM, BSI, Citizen Lab, Amnesty Tech, EFF,
        # Mozilla, Snowden-Dokumente, DSN-Berichte, BVT-U-Ausschuss,
        # peer-reviewed Forschung.
        # Politisch sensibles Thema — Pack distanziert sich von Pro/
        # Contra-Wertungen, präsentiert nur empirische + juristische Lage.
        if claim_mentions_datenschutz_cached(claim):
            tasks.append(cached("Datenschutz-Konsens", search_datenschutz, analysis))
            queried_names.append("Datenschutz-Konsens (EuGH + BVerfG + AT-VfGH + Datenschutz-Behörde AT + Bitkom + NOYB + LfM + BSI + Citizen Lab + Amnesty Tech + EFF + Mozilla)")
        # Sozialstaat-Pack (13 AT-spezifische Topics: Mindestsicherung-
        # Trittbrett-Mythos, Familienbeihilfe-Wirkung, Pflegegeld-7-Stufen,
        # Kinderbetreuungsgeld, Pension-Generationen, Wohnbeihilfe, Sozial-
        # hilfe-Reform-2019 (VfGH G164/2019), Notstandshilfe-Streichungs-
        # Diskurs, Studienbeihilfe, Bildungskarenz, Reha-Geld, Pflegende-
        # Angehörige, Familienbonus-Plus). Quellen: Statistik Austria +
        # BMSGPK Sozialministerium + WIFO + IHS + AK Wien + AMS + PVA +
        # AT-VfGH + OECD Social Indicators + Eurostat ESSPROS + Bertels-
        # mann + peer-reviewed Forschung (Lalive/Zweimüller AER 2009).
        # Politisch sensibles Thema — Pack distanziert sich von normativen
        # Wertungen, präsentiert nur empirische Lage + AT-Statistik.
        if claim_mentions_sozialstaat_cached(claim):
            tasks.append(cached("Sozialstaat-Konsens", search_sozialstaat, analysis))
            queried_names.append("Sozialstaat-Konsens (Statistik Austria + BMSGPK + WIFO + IHS + AK Wien + AMS + PVA + AT-VfGH + OECD + Eurostat ESSPROS + Bertelsmann)")
        # Demokratie-Pack (12 AT-/EU-/Welt-Topics: Wahlbeteiligung,
        # Briefwahl-Manipulation, Volksbegehren, Bundesrat, Wahlfälschung,
        # Verhältnis-vs-Mehrheitswahl, ePartizipation, Demokratie-Verfall,
        # Pressefreiheit, Korruption, US-Wahlsystem, Demokratie-
        # Zufriedenheit). Quellen: V-Dem + Freedom House + Transparency CPI
        # + RSF + IDEA + BMI + Statistik Austria + AT-VfGH + Eurobarometer.
        # HOCH SENSIBLES THEMA — Pack zitiert externe Indizes, übernimmt
        # KEINE eigene Klassifikation.
        if claim_mentions_demokratie_cached(claim):
            tasks.append(cached("Demokratie-Konsens", search_demokratie, analysis))
            queried_names.append("Demokratie-Konsens (V-Dem + Freedom House + Transparency CPI + RSF + IDEA + BMI + Statistik Austria + Eurobarometer)")
        # Landwirtschaft-Pack (13 Topics: GVO/Gentechnik, Bio-Landbau-
        # Erträge, Glyphosat-IARC-vs-EFSA, Saatgut-Konzentration, AT-Agrar-
        # Subventionen, Selbstversorgung, Vertical Farming, Massentierhaltung,
        # Pestizid-Rückstände, Düngemittel-Importabhängigkeit, Welternährung,
        # Bauern-Sterben, Klima-Landwirtschaft). Quellen: AGES + EFSA +
        # IARC + WHO + BMVL + BOKU + Statistik Austria + FAO + IPES-Food
        # + Wagenigen UR + peer-reviewed (Seufert 2012 Nature, Ponisio 2015,
        # Smith 2019 NatComm). MITTEL SENSIBLES THEMA — Pack distanziert
        # sich von Pro/Contra-Bio-/Konventional-/GVO-Wertung.
        if claim_mentions_landwirtschaft_cached(claim):
            tasks.append(cached("Landwirtschaft-Konsens", search_landwirtschaft, analysis))
            queried_names.append("Landwirtschaft-Konsens (AGES + EFSA + IARC + WHO + BMVL + BOKU + Statistik Austria + FAO + IPES-Food + Wagenigen UR)")
        # Welthandel-Pack (12 Topics: China-Lieferketten, Made-in-Germany,
        # TRIPS-Pharma, Welthandel-Gewinner, AT-Export-Quote, EU-Binnenmarkt,
        # Handelsbilanz-Defizit, Brexit-Folgen, Russland-Sanktionen,
        # Subventions-Kriege IRA, AT-Energie-Importabhängigkeit, China-Solar-
        # Dominanz). Quellen: Statistik Austria + WIFO + IFO + Bank of England
        # + LSE Centre for Economic Performance + Weltbank + IEA + BNEF +
        # WTO + UNCTAD + BCG + McKinsey + CSIS + peer-reviewed (Piketty +
        # Saez + Krugman + Heckscher-Ohlin + Cecchini-Bericht). HOCH SENSIBLES
        # THEMA Globalisierung — Pack distanziert sich von Pro/Contra-Wertung.
        if claim_mentions_welthandel_cached(claim):
            tasks.append(cached("Welthandel-Konsens", search_welthandel, analysis))
            queried_names.append("Welthandel-Konsens (Statistik Austria + WIFO + IFO + Bank of England + LSE + Weltbank + IEA + BNEF + WTO + UNCTAD)")
        # Inklusion-Pack (12 Topics: Autismus-/ADHS-/Down-Syndrom-Mythen,
        # IQ-Förderung, Inklusions-Quoten-Effekte, Pflegeheim-Realität AT,
        # ICF vs medizinisches Modell, UN-BRK 2006, Autismus-Therapien,
        # Hochsensibilität/Hochbegabung, Barrierefreiheit AT, Schule-vs-
        # Sonderschule). Quellen: DSM-5 + ICD-11 + UN-BRK CRPD 2006 + WHO
        # ICF 2001 + CDC + DKHWB + Cochrane + Hattie 2009/2023 + Flynn 1987
        # + Heckman NBER + Aron 1996 + Greven 2019 + Lovaas 1987 + Dawson
        # 2010 + TEACCH + ASAN + Statistik Austria + BMSGPK + AT BGStG +
        # EU EAA + ÖAR + peer-reviewed. HOCH SENSIBLES THEMA Behinderung —
        # Pack distanziert sich von Defizit-orientiertem medizinischem
        # Modell zugunsten bio-psycho-sozialem ICF/UN-BRK-Modell.
        if claim_mentions_inklusion_cached(claim):
            tasks.append(cached("Inklusion-Konsens", search_inklusion, analysis))
            queried_names.append("Inklusion-Konsens (DSM-5 + ICD-11 + UN-BRK 2006 + WHO ICF 2001 + CDC + DKHWB + Cochrane + Hattie + Flynn + Heckman + Aron + Lovaas + TEACCH + Statistik Austria + BMSGPK + AT BGStG + EU EAA + ASAN + ÖAR)")
        # Sicherheitspolitik-Pack (12 Topics: AT-Neutralität BVG 1955,
        # Wehrpflicht-Reform 2013, NATO-Diskurs, EU-Militärfonds PESCO,
        # Drohnen-Krieg-Empirie, Atomwaffen, Bundesheer-Personal-Krise,
        # Sky Shield, Russland-Bedrohung, Krim/Donbas-Völkerrecht, Cyber-
        # Verteidigung, Hybrid-Krieg). Quellen: AT BVG 1955 + AT-VfGH +
        # B-VG + UN-Resolutionen 68/262 + ES-11/4 + ICJ + EuGH + BVerwG +
        # NATO Strategic Concept 2022 + EU PESCO + EU Strategic Compass +
        # EU Hybrid Toolbox + SIPRI + RAND + DSN + BMLV + BMI + Hybrid CoE
        # Helsinki + peer-reviewed. SEHR HOCH SENSIBLES THEMA — Pack
        # zitiert NUR völker-/verfassungs-/rechtliche Fakten, KEINE
        # Pro/Contra-NATO/Russland/Aufrüstungs-Wertung.
        if claim_mentions_sicherheitspolitik_cached(claim):
            tasks.append(cached("Sicherheitspolitik-Konsens", search_sicherheitspolitik, analysis))
            queried_names.append("Sicherheitspolitik-Konsens (AT BVG 1955 + AT-VfGH + B-VG + UN-Resolutionen + ICJ + EuGH + NATO Strategic Concept 2022 + EU PESCO + EU Strategic Compass + EU Hybrid Toolbox + SIPRI + RAND + DSN + BMLV + BMI + Eurobarometer)")
        # OurWorldInData (OWID, CC-BY 4.0): 31 hochwertige Indikatoren zu
        # Klima/Energie/Gesundheit/Wirtschaft/Demografie. Triggert wenn die
        # Claim-Analysis category zu (health|climate|economy|demographics)
        # passt ODER ein DE/EN-Keyword aus der Indikator-Whitelist matcht.
        # On-Demand-CSV-Fetch von ourworldindata.org/grapher/{slug}.csv für
        # AT/DE/CH/Welt-Vergleich, max 3 Indikatoren pro Claim.
        if (analysis.get("category") in ("health", "climate", "economy", "demographics")
                or analysis.get("entities") or analysis.get("keywords")):
            tasks.append(cached("OurWorldInData", search_owid, analysis))
            queried_names.append("OurWorldInData (CC-BY 4.0)")
        # V-Dem (Varieties of Democracy) — siehe Block oben (Phase 4a)
        # mit _claim_mentions_vdem als Trigger.
        # Wayback Machine CDX (Internet Archive): URL-Archiv-Lookup —
        # triggert wenn der Claim eine URL oder Domain enthält.
        if claim_has_url_cached(claim):
            tasks.append(cached("Wayback", search_wayback, analysis))
            queried_names.append("Wayback Machine (Internet Archive)")
        # Crossref REST API (frei, mailto-polite-pool): DOI-Resolution
        # + Paper-Search. Triggert wenn der Claim eine DOI enthält ODER
        # paper-keywords (Studie/Forschung/Journal/etc.) + Search-Query.
        if _extract_dois(claim) or _claim_mentions_crossref(claim, analysis):
            tasks.append(cached("Crossref", search_crossref, analysis))
            queried_names.append("Crossref")
        # GBIF Biodiversity API (frei, kein Token): Tier-/Pflanzen-Vorkommen
        # in AT via Beobachtungs-Counts. Triggert wenn Spezies-Keyword
        # (Wolf/Luchs/Bär/...) + Geo-Bezug (Österreich/Alpen/...) ODER
        # Population-Marker (Vorkommen/Bestand/Sichtung/...).
        if claim_triggers_gbif(claim):
            tasks.append(cached("GBIF", search_gbif, analysis))
            queried_names.append("GBIF Biodiversity")
        # CORDIS Bulk-Cache (CC-BY 4.0): EU-Forschungsprojekte aus
        # Horizon Europe + Horizon 2020 (~56k Projekte, Slim-Cache).
        # Triggert wenn Claim Horizon/CORDIS/ERC/Marie-Curie/MSCA-Keyword
        # enthält ODER „EU" + Forschungs-Marker.
        if claim_triggers_cordis(claim):
            tasks.append(cached("CORDIS", search_cordis, analysis))
            queried_names.append("CORDIS EU Research")
        # OpenAQ v3 (Air-Quality-Sensor-Daten weltweit, CC-BY 4.0):
        # ⚠ braucht OPENAQ_API_KEY env-var — graceful skip falls nicht
        # gesetzt. Triggert wenn Luftqualitäts-Keyword (PM2.5/NO2/Smog/
        # Feinstaub) + Stadt-Name aus 42-Cities-Whitelist im Claim.
        if claim_mentions_air_quality(claim):
            tasks.append(cached("OpenAQ", search_openaq, analysis))
            queried_names.append("OpenAQ Air Quality")
        # Wikidata SPARQL (CC0): strukturierte Faktenbasis via 10
        # kuratierte SPARQL-Templates (Person-Lebensdaten, Politiker-
        # Amtszeit, Land-Hauptstadt/Bevölkerung, Org-Gründung, Werk-
        # Autor, Erfindung, Geographie, Person-Partei). Komplementär
        # zu Wikipedia (unstrukturiert) — Wikidata ist maschinenlesbar.
        if claim_triggers_wikidata(claim, analysis):
            tasks.append(cached("Wikidata", search_wikidata, analysis))
            queried_names.append("Wikidata SPARQL")
        # Freedom House Freedom in the World (Static-First-Pre-Cache wie
        # V-Dem): 55 Länder mit total_score 0-100, PR/CL-Scores und Status
        # Free/Partly Free/Not Free. Komplementär zu V-Dem (continuous 0-1)
        # mit Schwellen-Status.
        # Die AUSGABE nennt die Ausgabe aus report_year der JSON — hier steht
        # bewusst KEINE Jahreszahl mehr. Bis zur QA-Batterie vom 2026-09-06
        # lautete das Dispatch-Label "Freedom House FIW 2024", obwohl die
        # Daten seit PR #133 auf FIW 2026 stehen: PR #133 hatte Service und
        # Daten entjahrt, dieses zweite Namensraum-Literal aber uebersehen
        # (Marker-Drift, PR #74 — es gibt Service-`source` UND Dispatch-Label).
        if claim_mentions_freedom_house_cached(claim):
            tasks.append(cached("FreedomHouse", search_freedom_house, analysis))
            queried_names.append("Freedom House")
        # arXiv Preprint-API (frei, Cornell-Hosting, Atom-XML):
        # ~2 Mio Preprints seit 1991. Triggert bei arXiv-ID im Claim
        # (Regex 2401.12345 oder hep-th/9501001) ODER STEM-Research-
        # Keyword + analysis-Queries. ⚠ Synthesizer behandelt Preprints
        # als nicht-peer-reviewed.
        if _extract_arxiv_ids(claim) or _claim_mentions_preprint_research(claim, analysis):
            tasks.append(cached("arXiv", search_arxiv, analysis))
            queried_names.append("arXiv (Preprints)")
        # UN Comtrade (frei, M49-Codes + HS-Klassifikation): bilaterale
        # Handelsflüsse Reporter↔Partner × HS-Chapter × Jahr. Triggert
        # bei Trade-Keyword + ≥1 Land ODER ≥2 Länder. Optional API-Key
        # via env-var COMTRADE_API_KEY für höhere Limits.
        if claim_mentions_trade(claim, analysis):
            tasks.append(cached("UNComtrade", search_uncomtrade, analysis))
            queried_names.append("UN Comtrade")
        # EIGE Live-RSS (European Institute for Gender Equality, Vilnius):
        # aktuelle Newsroom-Items zu Gleichstellung, EU-Direktiven, neue
        # EIGE-Berichte. Komplementär zum statischen gleichstellung_pack.
        # Service eigene Trigger-Logik (entity/query-match auf RSS-Items).
        if analysis.get("entities") or analysis.get("factcheck_queries") or analysis.get("pubmed_queries"):
            tasks.append(cached("EIGE", search_eige, analysis))
            queried_names.append("EIGE")
        # OpenAlex covers all scientific disciplines — query for any claim with search terms
        if analysis.get("pubmed_queries"):
            tasks.append(cached("OpenAlex", search_openalex, analysis))
            queried_names.append("OpenAlex")
        # Europe PMC: European life science literature, same categories as PubMed
        if analysis.get("category") in pubmed_categories and analysis.get("pubmed_queries"):
            tasks.append(cached("EuropePMC", search_europe_pmc, analysis))
            queried_names.append("Europe PMC")
        # ClinicalTrials.gov: clinical studies for health/medication claims
        if analysis.get("category") in ("health", "medication") and analysis.get("pubmed_queries"):
            tasks.append(cached("ClinicalTrials", search_clinicaltrials, analysis))
            queried_names.append("ClinicalTrials.gov")
        # Semantic Scholar: AI-powered search with TLDR summaries
        if analysis.get("pubmed_queries"):
            tasks.append(cached("SemanticScholar", search_semantic_scholar, analysis))
            queried_names.append("Semantic Scholar")
        # NIH MedlinePlus (National Library of Medicine): patient-facing
        # health topic search — ergänzt PubMed/Europe PMC um konsumenten-
        # taugliche Krankheits-/Symptom-Edukation, US-Behörden-Sicht.
        # Trigger gleich wie PubMed (analysis.pubmed_queries vorhanden).
        if analysis.get("pubmed_queries"):
            tasks.append(cached("MedlinePlus", search_medlineplus, analysis))
            queried_names.append("NIH MedlinePlus")
        # CDC Newsroom (Centers for Disease Control): Public-Health-RSS,
        # Outbreak-Berichte, US-Behörden-Sicht auf aktuelle Gesundheits-
        # Themen. Trigger: pubmed_queries vorhanden ODER spezifische
        # Outbreak-/Seuche-Stichworte (CDC-Service eigene Filter-Logik).
        if analysis.get("pubmed_queries") or analysis.get("ecdc_relevant"):
            tasks.append(cached("CDCNewsroom", search_cdc_newsroom, analysis))
            queried_names.append("CDC Newsroom")
        # CDC Open Data (Socrata-Catalog data.cdc.gov): strukturierte
        # Public-Health-Datasets — Vaccination, Surveillance, Mortality,
        # BRFSS, Wastewater. Komplementär zu CDC Newsroom (News-Items).
        # Service eigene Trigger-Heuristik (_relevant_query_for_cdc filtert
        # auf Public-Health-Marker im Query).
        if analysis.get("pubmed_queries"):
            tasks.append(cached("CDCOpenData", search_cdc_open_data, analysis))
            queried_names.append("CDC Open Data")
        # GDELT v2 Global Knowledge Graph (BigQuery, gdelt-bq.gdeltv2.gkg_partitioned):
        # globale News-Knowledge-DB mit 15-min-Update, ~100k+ Quellen weltweit.
        # Aggregiert Persons + Organizations + Locations + Themes + Tone aus
        # globalen News. Komplementär zu Faktencheck-RSS (redaktionelle
        # Bewertungen) + News-RSS (einzelne Quellen). Service skippt graceful
        # wenn GOOGLE_APPLICATION_CREDENTIALS / GDELT_BIGQUERY_PROJECT fehlen.
        # Trigger: claim hat ≥1 Entity (Persons/Orgs/Locations).
        if analysis.get("entities"):
            tasks.append(cached("GDELT", search_gdelt, analysis))
            queried_names.append("GDELT v2 GKG")
        # Wikipedia (REST API, DE-first + EN-Fallback): enzyklopädische
        # Definitionen + Mehrheits-Konsens-Zusammenfassungen. Komplementär
        # zu PubMed (Forschung) + GDELT (News) + Faktencheck-RSS (Reviews).
        # Trigger: claim hat ≥1 Entity. Lookup-Strategie: DE-direct →
        # DE-search-fallback → EN-direct → EN-search-fallback.
        if analysis.get("entities"):
            tasks.append(cached("Wikipedia", search_wikipedia, analysis))
            queried_names.append("Wikipedia")
        # NIH ClinVar (NCBI Genetic Variant Database): variant-level
        # clinical significance. Komplementär zu PubMed (Forschung) +
        # MedlinePlus (Edukation). Service eigene Trigger-Logik:
        # nur bei Genetik-Stichworten ODER Gen-Name-Pattern im Claim.
        if analysis.get("pubmed_queries"):
            tasks.append(cached("ClinVar", search_clinvar, analysis))
            queried_names.append("NIH ClinVar")

        # Fix #6 (Minimal-Absicherung): `tasks` und `queried_names` werden in
        # ~191 Dispatch-Stellen von Hand parallel gepflegt und sind weiter
        # unten index-aligned (queried_names[i] gehört zu task_objects[i]).
        # Diese Invariante MUSS halten — ein vergessenes/zusätzliches .append()
        # beim Hinzufügen einer neuen Quelle verschiebt sonst alle Quellen-
        # Namen. Die Assertion fängt das beim ersten Request in Dev/Test/CI,
        # bevor es zu falscher Quellen-Attribution in Production führt.
        assert len(tasks) == len(queried_names), (
            f"Dispatch-Misalignment: {len(tasks)} tasks vs "
            f"{len(queried_names)} queried_names — ein .append()-Paar ist "
            f"unvollständig (siehe Dispatch-Block oben)."
        )

        # Use asyncio.wait so completed tasks return results even if others time out
        valid_results = []
        valid_names: list[str] = []  # index-aligned with valid_results
        if tasks:
            task_objects = [asyncio.ensure_future(t) for t in tasks]
            done, pending = await asyncio.wait(task_objects, timeout=45.0)
            if pending:
                pending_names = [queried_names[i] for i, t in enumerate(task_objects) if t in pending]
                logger.warning(f"Source queries timed out after 45s: {pending_names}")
                for t in pending:
                    t.cancel()
            for i, t in enumerate(task_objects):
                if t in done:
                    try:
                        r = t.result()
                        logger.info(f"Source {i} ({queried_names[i]}) returned {len(r.get('results', []))} results")
                        valid_results.append(r)
                        valid_names.append(queried_names[i])
                    except Exception as e:
                        logger.warning(f"Source {i} ({queried_names[i]}) failed: {e}")

        # Pre-rerank counts (for logging only — the authoritative count is
        # computed AFTER synthesize_results, because the semantic re-ranker
        # inside the synthesizer filters off-topic entries and may empty
        # a source's result list entirely).
        pre_rerank_hits = sum(1 for r in valid_results if r.get("results"))

        # Step 3: Synthesize results with Mistral.
        # Streaming variant: we run synthesize_results in a background task
        # with an on_chunk callback that pushes deltas onto an asyncio.Queue,
        # and emit them as 'synth_chunk' SSE events to the frontend. This
        # turns the ~11 s synthesizer wait from a frozen spinner into a live
        # progress indicator (first chunk typically arrives in <1 s).
        yield {"event": "step", "data": json.dumps({"step": "synthesize"})}
        try:
            logger.info(f"Synthesizing {len(valid_results)} source results")

            chunk_queue: asyncio.Queue = asyncio.Queue()
            DONE = object()

            async def _on_chunk(text: str) -> None:
                await chunk_queue.put(text)

            async def _synth_runner():
                try:
                    return await synthesize_results(
                        claim, analysis, valid_results, lang=lang,
                        on_chunk=_on_chunk,
                    )
                finally:
                    await chunk_queue.put(DONE)

            synth_task = asyncio.create_task(_synth_runner())

            chars_streamed = 0
            while True:
                item = await chunk_queue.get()
                if item is DONE:
                    break
                chars_streamed += len(item)
                yield {
                    "event": "synth_chunk",
                    "data": json.dumps({
                        "delta": item,
                        "total_chars": chars_streamed,
                    }, ensure_ascii=False),
                }

            synthesis = await synth_task
            logger.info(
                f"Synthesis verdict: {synthesis.get('verdict')} "
                f"(streamed {chars_streamed} chars)"
            )
        except ValueError as e:
            if "MISTRAL_CREDITS_EXHAUSTED" in str(e):
                logger.error("Mistral API credits exhausted")
                yield {"event": "error", "data": json.dumps({"detail": "MISTRAL_CREDITS_EXHAUSTED"})}
                return
            # Same defensive pattern as in analyze: emit clean error event
            # rather than re-raising into the SSE generator.
            logger.error(f"Synthesis ValueError: {e}", exc_info=True)
            yield {"event": "error", "data": json.dumps({"detail": "Fehler bei der Ergebnis-Synthese. Bitte erneut versuchen." if lang == "de" else "Synthesis failed. Please try again."})}
            return
        except Exception:
            logger.error("Synthesis failed", exc_info=True)
            yield {"event": "error", "data": json.dumps({"detail": "Fehler bei der Ergebnis-Synthese. Bitte erneut versuchen." if lang == "de" else "Synthesis failed. Please try again."})}
            return

        # Post-rerank recount: the reranker mutates each source dict's
        # "results" list in place, so re-inspect after synthesis. A source
        # whose results were all filtered as off-topic should no longer
        # count as a "hit" for the frontend badge.
        sources_with_results = [r for r in valid_results if r.get("results")]
        hit_names = [valid_names[i] for i, r in enumerate(valid_results) if r.get("results")]
        post_rerank_hits = len(sources_with_results)
        if post_rerank_hits != pre_rerank_hits:
            logger.info(
                f"Source coverage after rerank: {post_rerank_hits}/{len(valid_results)} "
                f"(was {pre_rerank_hits} pre-rerank — reranker dropped "
                f"{pre_rerank_hits - post_rerank_hits} source(s) as off-topic)"
            )

        # If no source returned results, override verdict and suppress LLM opinion.
        # NB: prüft post-rerank Treffer-Präsenz (Relevanz) und läuft NACH dem
        # synthesizer-internen `not real_urls`-Check (Evidenz-URL-Präsenz).
        # Beide sind absichtlich getrennte Bedingungen (können bei URL-losen
        # Pack-Treffern divergieren) — kein Dedup ohne Verhaltens-Re-Test.
        if not sources_with_results:
            synthesis["verdict"] = "unverifiable"
            synthesis["confidence"] = 0.0
            synthesis["summary"] = (
                "No sources returned relevant results. The claim cannot be verified based on available data."
                if lang == "en" else
                "Keine Quelle lieferte relevante Ergebnisse. Die Behauptung kann auf Basis der verfügbaren Daten nicht überprüft werden."
            )
            synthesis["nuance"] = None
            synthesis["evidence"] = []

        synthesis["analysis"] = analysis
        # Export-Sanitization (Audit 2026-07-07): interne Pipeline-Marker
        # (STRUKTURELL-FALSCH-Prefix, "Kernsatz fuer synthesizer:", GKG-
        # Offsets, HTML-Entities) aus der user-sichtbaren Quellen-Kopie
        # strippen. Der Synthesizer-Prompt wurde oben bereits gebaut und
        # bleibt unangetastet.
        try:
            from services._export_sanitize import sanitize_sources_for_export
            synthesis["raw_sources"] = sanitize_sources_for_export(valid_results)
        except Exception as e:
            logger.warning(f"export sanitization failed (non-blocking): {e}")
            synthesis["raw_sources"] = valid_results
        synthesis["source_coverage"] = {
            "queried": len(tasks),
            "with_results": len(sources_with_results),
            "names": hit_names,
            "all_names": queried_names,
        }
        # Konfidenz-Kalibrierung (Vorschlag C — Hybrid):
        # Cap die LLM-Konfidenz basierend auf objektiven Quellen-Metriken.
        # Authoritative-Pack-Boost: kuratierte Static-First-Packs zaehlen
        # als methodisch starke Quellen (mildere Caps).
        try:
            from services.confidence_calibration import (
                calibrate_confidence,
                extract_pack_directive_floor,
            )
            # Pack-Direktiven-Floor (50-Claim-QA 2026-07-09): explizite
            # Konfidenz-Direktiven kuratierter Packs ("Verdict false bei
            # 0.95") heben die Kalibrierung an, wenn das finale Label der
            # Direktive entspricht. Aus den UN-sanitisierten Ergebnissen
            # extrahiert (valid_results — die Direktiven stehen dort).
            _floor = extract_pack_directive_floor(
                valid_results, synthesis.get("verdict"))
            calibrated, cal_debug = calibrate_confidence(
                raw_conf=synthesis.get("confidence"),
                source_coverage=synthesis["source_coverage"],
                evidence=synthesis.get("evidence", []),
                sources_used=hit_names,
                claim=claim,
                directive_floor=_floor,
            )
            synthesis["confidence"] = calibrated
            synthesis["_confidence_calibration"] = cal_debug
        except Exception as e:
            logger.warning(f"confidence_calibration failed (non-blocking): {e}")

        # Quick-Win #5: Degraded-Analysis-Guard. Wenn der Claim-Analyzer nur
        # den _fallback liefern konnte (unparsebares Mistral-JSON), cap die
        # Konfidenz + transparenter Hinweis statt selbstsicheres Verdict auf
        # reduzierter Quellen-Basis. Lauft NACH der Kalibrierung, damit der
        # Cap auch den kalibrierten Wert begrenzt. Capped <0.8 verhindert
        # zugleich, dass der verdict_cache den degradierten Lauf speichert.
        try:
            from services.verdict_postprocess import (
                apply_analysis_fallback_cap, apply_unbelegt_cap,
                apply_vage_menge_cap,
            )
            apply_analysis_fallback_cap(synthesis, analysis, lang)
            # Nach dem Fallback-Cap: ein Verdict ohne zitierbaren Beleg darf
            # nicht selbstsicher ausgeliefert werden (QA50F, Klasse E).
            apply_unbelegt_cap(synthesis, lang)
            # Und eine Mengenangabe ohne Schwelle („kaum", „viele") ist eine
            # Auslegungsfrage — nicht mit 0,9 ausliefern (QA50F-Befund 5).
            apply_vage_menge_cap(synthesis, claim, lang)
        except Exception as e:
            logger.warning(f"analysis_fallback_cap failed (non-blocking): {e}")

        # Laufzeit-Schutz (Messung U, Bauentwurf B1): bekannte tote Links in
        # Belegen UND Quellenliste verlieren ihr url-Feld. Liest nur die
        # Statusdatei des Waechters (im Thread, mtime-gecacht) — kein HTTP
        # im Request. Vor dem Cache, damit auch der Cache sauber ist.
        await _url_schutz(synthesis)

        # Hebel #4: Verdict in den Semantic-Cache schreiben (TTL 30 Min,
        # nur wenn Confidence ≥ 0.8 + Verdict != unverifiable). Filtert
        # Stream-Loss-Artefakte aus.
        try:
            _vc.put(claim, synthesis, lang)
        except Exception as e:
            logger.warning(f"verdict_cache.put failed (non-blocking): {e}")
        yield {"event": "result", "data": json.dumps(synthesis, ensure_ascii=False)}
        yield {"event": "done", "data": "{}"}

    return EventSourceResponse(event_stream(), ping=15)


@app.get("/api/health")
async def health():
    """Basic readiness — process up + can respond."""
    return {"status": "ok"}


@app.get("/api/health/full")
async def health_full():
    """Vollständige Bereitschafts-Prüfung — inklusive ML-Modelle.

    Stress-Tests sollten nach Backend-Rebuild auf diesen Endpoint
    warten (statt /api/legal), damit SpaCy + sentence-transformers
    geladen sind, bevor erste Claims gefeuert werden. Vermeidet
    Stream-Loss-Artefakte bei concurrency>=2 in den ersten 30-90
    Sekunden nach Container-Start.

    Returns 200 nur wenn:
      - SpaCy de_core_news_lg + en_core_web_sm geladen
      - sentence-transformers paraphrase-multilingual-MiniLM-L12-v2
        geladen
      - Static-Cache initialisiert
      - LLM-Auth-Pfad nicht nachweislich tot (QA50D HOCH 2)
    Returns 503 sonst.

    Der LLM-Check kam 2026-08-08 dazu: am 29.07. war der Dienst ~12 h
    vollständig ausgefallen (Mistral-Key → 401, jeder Claim brach ab),
    während Container-Healthcheck, Website und CI grün meldeten. Der
    Healthcheck prüfte damals `/api/legal` — einen statischen Endpunkt
    ohne LLM-Beteiligung. Merksatz: „healthy" ≠ funktionsfähig, solange
    der teuerste externe Abhängigkeitspfad nicht berührt wird.
    """
    from fastapi import HTTPException
    checks: dict[str, bool] = {}
    details: dict[str, str] = {}

    # SpaCy NER-Pipelines (Lazy-Loading triggern via _load_models)
    try:
        from services import ner as _ner
        _ner._load_models()
        checks["spacy_de"] = _ner._nlp_de is not None
        checks["spacy_en"] = _ner._nlp_en is not None
    except Exception as e:
        logger.warning(f"health/full: spacy check failed: {e}")
        checks["spacy_de"] = False
        checks["spacy_en"] = False

    # sentence-transformers (Reranker-Backup + Verdict-Cache)
    try:
        from services._reranker_backup import _get_model as _get_st
        m = _get_st()
        checks["sentence_transformers"] = m is not None
    except Exception as e:
        logger.warning(f"health/full: sentence-transformers check failed: {e}")
        checks["sentence_transformers"] = False

    # Static-Cache initialisiert (mind. 1 fact-pack geladen)
    try:
        from services._static_cache import load_json_mtime_aware
        eso = load_json_mtime_aware(
            os.path.join(os.path.dirname(os.path.abspath(__file__)),
                         "data", "esoterik_pack.json")
        )
        checks["static_cache"] = eso is not None and "facts" in (eso or {})
    except Exception as e:
        logger.warning(f"health/full: static_cache check failed: {e}")
        checks["static_cache"] = False

    # LLM-Auth-Pfad (QA50D HOCH 2). TRI-STATE: nur ein nachweislich
    # abgelehnter Key (401/403) ist ein Fehler. "Unbekannt" (Timeout,
    # Netzfehler, 429, 5xx) zählt als OK — ein Upstream-Schluckauf darf
    # den Container nicht unhealthy flappen lassen. Das Ergebnis ist
    # 300 s gecacht, der 30-s-Healthcheck berührt die API also
    # höchstens alle 5 Minuten und verbraucht dabei keine Tokens.
    try:
        from services.ollama import check_llm_auth
        _llm = await check_llm_auth()
        checks["llm_auth"] = _llm["ok"] is not False
        details["llm_auth"] = _llm["detail"]
        if _llm["ok"] is None:
            details["llm_auth"] += " (nicht entscheidbar → zählt als OK)"
    except Exception as e:
        logger.warning(f"health/full: llm_auth check failed: {e}")
        checks["llm_auth"] = True  # Probe selbst kaputt ≠ Dienst kaputt
        details["llm_auth"] = f"Probe-Fehler: {type(e).__name__}"

    all_ok = all(checks.values())
    if not all_ok:
        # 503 Service Unavailable — Startup-Phase ODER toter LLM-Pfad
        raise HTTPException(status_code=503, detail={
            "status": "degraded" if checks.get("llm_auth") is False
                      else "starting",
            "checks": checks,
            "details": details,
        })
    return {"status": "ready", "checks": checks, "details": details}


@app.get("/api/legal")
async def legal():
    name = os.getenv("IMPRESSUM_NAME", "")
    email = os.getenv("IMPRESSUM_EMAIL", "")
    location = os.getenv("IMPRESSUM_LOCATION", "")
    if name and email:
        return {"configured": True, "name": name, "email": email, "location": location}
    return {"configured": False}
