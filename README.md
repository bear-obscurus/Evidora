# Evidora

*Evid(ence) + ora(re) — Evidence speaks for itself*

A European fact-checking service against misinformation — powered by the Mistral Cloud API (EU servers, Paris; production runs `mistral-medium-latest`) or, for local development, a local LLM (Mistral 7B via Ollama).

Evidora automatically verifies claims against **191 scientific and institutional sources** — **107 live-API connectors** ([see quality benchmarks](#quality-benchmarks)) spanning science (PubMed, Europe PMC, OpenAlex, Semantic Scholar, ClinicalTrials.gov, Crossref, arXiv, **ERIC**, **AHRQ**, **USPSTF**, **NBER**), fact-checkers (GADMO, Snopes, Correctiv, Full Fact, Bellingcat, FactCheck.org), health authorities (WHO, EMA, EFSA, ECDC, NIH MedlinePlus, NCBI ClinVar, CDC×2, **openFDA**), climate (Copernicus, EEA, NASA GISS, Berkeley Earth, **CAMS**, **ERA5**, **NOAA**, **GeoSphere SPARTACUS**, **UBA-AT**, **Global Carbon Budget**, **EDGAR JRC**, **IRENA**), economy/finance (Eurostat, OECD, World Bank, ECB, OeNB, Statistik Austria, WIFO+IHS, UN Comtrade, **DBnomics** Meta-Hub, **IMF** WEO, **BIS**, **WITS**, **WGI**, **OECD SDMX**, **OeNB SDMX**, **CEPII** BACI, **EBA** Risk Dashboard, **ILOSTAT**, **FRED**, **WID.world**), democracy/rule-of-law (V-Dem, Freedom House, Transparency CPI, RSF, IDEA, SIPRI, **BTI**, **WJP Rule of Law**, **Constitute** + Bill-of-Rights-Enrichment, **Polity 5**, **ParlGov**), security/tech (**NIST NVD**, **MITRE ATT&CK**, **AI Incident Database**, **EDPB**, **Mozilla Observatory**), culture/geography (Wikipedia, Wikidata, **OSM Nominatim**, **GeoNames**, **DOAB** + DE-EN-Topic-Map, **Europeana**, **DPLA**, **UNECE** + City-Detection, **UNESCO World Heritage**, **UNESCO UIS**, **ÖAW EPUB**, **ESPON**, **Getty**), migration/displacement (UNHCR, Frontex, **UCDP** Uppsala Conflict Data, **IDMC**), wildlife (**IUCN Red List**, **CITES**), accessibility (**WCAG 2.2**, **WebAIM Million**), religion (**ARDA**, **CARA**), news (GDELT v2 GKG via BigQuery, Wayback Machine CDX) plus **78 static-first topic services** — including **40 curated `*_pack.json` packs** (485 facts; 693 facts across all 63 curated data files) — and **6 hybrid connectors** (static core + live refresh), covering Austria/DACH-specific domains: science consensus, energy, medicine, climate, mental health, oncology, addiction, digital family, finance/investments, everyday myths, traffic safety, animal welfare, cybersecurity, food safety, gender equality, religious communities, economic policy, housing, labor market, mobility, data protection, social state, democracy, agriculture, world trade, inclusion, and security policy.

**Live Demo:** [https://evidora.eu](https://evidora.eu)

**Quality assurance:** transfer-QA runs with expectations fixed *before* the run — latest: QA50I (2026-10-20), **87/98 = 88 % raw**. Since 2026-11-05 a 1,300-variant phrasing battery measures how robust source routing is against the way people actually type: today **67 %** of colloquial variants still reach the curated fact that the clean phrasing reaches (live-source switches: **53 %**). See [Quality benchmarks](#quality-benchmarks) and [ARCHITECTURE.md §4.4](ARCHITECTURE.md) for the methodology.

> ⚠️ This project is under active development. The online version uses the Mistral Cloud API (EU servers, Paris) for AI analysis.

## Features

- **Local or Cloud LLM** — Run locally via Ollama (Mistral 7B) or use the Mistral API (EU servers, Paris) for cloud deployment
- **191 source connectors** — Scientific databases, systematic reviews, clinical trials, official EU/UN/OECD/Austrian statistics, climate data, disease surveillance, court rulings, parliamentary records, electoral data, disinformation databases, vulnerability databases (NVD + OSV), governance + economic aggregators (WGI/IMF/BIS/DBnomics), AI-incident reports, geocoding + cultural heritage, and curated topic packs (see table below)
- **Static-first topic services** — Curated facts (`data/*.json`) with deterministic triggers (spelling-normalized, word-boundary aware, plus a typo-tolerant and an English-glossary pass), so well-known claims hit sourced answers without an extra API roundtrip. **40 thematic packs (485 facts)** — part of **78 static-first services** total — cover Austrian/DACH-specific questions across science, medicine, climate, economy, politics, justice, social state, agriculture, security policy, inclusion, and more. See [ARCHITECTURE.md §3](ARCHITECTURE.md)
- **Hot-reload of static data** — Edits to `data/*.json` go live without a backend restart (mtime-aware cache + verdict-cache version-suffix)
- **Cross-validation** — Primary sources (PubMed, WHO, Eurostat) are weighted higher than secondary sources (fact-checkers)
- **Multi-country ranking** — Superlative claims ("highest", "most") automatically query all EU-27 countries for a full ranking
- **Multi-dimensional context** — Prevents one-metric verdicts by injecting methodological caveats (energy safety: 7 dimensions; PISA: 7 education dimensions; CO₂: territorial vs. consumption-based; migration: asylum vs. total; GDP: welfare vs. output)
- **Hallucination filtering** — Evidence URLs are verified against actual source results
- **Input hardening** — Unicode normalization, control character stripping, OData injection prevention, 500-character claim limit
- **Prompt injection defense** — User claims are wrapped in XML delimiters with explicit LLM instructions to ignore embedded commands
- **Privacy by design** — No cookies, no tracking. Logs contain neither IP addresses nor claim text (claim words are redacted before anything is written); the exact retention periods are in the privacy statement on [evidora.eu](https://evidora.eu)
- **Bilingual** — Full German/English interface (DE/EN toggle)
- **Accessible** — ARIA labels, keyboard navigation, skip links, semantic landmarks
- **SpaCy NER** — Named entity recognition enriches claim analysis with deterministic GPE/DATE/ORG entities (German lg + English sm models)
- **Semantic reranking** — Sentence Transformers (multilingual MiniLM) rerank source results by relevance. A cosine backup trigger remains in 12 services; for the curated packs it was switched off in July 2026 because it pulled in off-topic facts
- **Search history** — Last 10 checks stored locally (localStorage), no server storage
- **PDF export** — Save fact-check results as PDF
- **Share button** — Copy result link to clipboard (with fallback for HTTP/older browsers)
- **Claim writing tips** — Built-in guidance for formulating precise, checkable claims
- **Background data updates** — Static datasets (PISA, OWID COVID, Statistik Austria) are automatically refreshed; eleven cron jobs on production watch phrasing drift, data age, cut-off dates, dead links, source liveness, the end-to-end pipeline (canary), the answering model and the backups — see [ARCHITECTURE.md §4.2](ARCHITECTURE.md)

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (includes Docker Compose)
- [Ollama](https://ollama.com/) with the `mistral` model (not needed if using Mistral API):
  ```bash
  ollama pull mistral
  ```
- **~6 GB RAM** available for Mistral 7B inference (local mode only)
- Ports **3000** (frontend) and **8000** (backend) must be free

## Quickstart

### 0. Configure Ollama for Docker access

By default, Ollama only listens on `localhost`. Docker containers need network access, so you must configure Ollama to listen on all interfaces:

**Linux (systemd):**
```bash
sudo systemctl edit ollama
```
Add the following:
```ini
[Service]
Environment="OLLAMA_HOST=0.0.0.0:11434"
```
Then restart:
```bash
sudo systemctl daemon-reload
sudo systemctl restart ollama
```

**macOS:** Ollama Desktop already listens on all interfaces — no changes needed.

**Windows:** Set the environment variable `OLLAMA_HOST=0.0.0.0:11434` in System Settings → Environment Variables, then restart Ollama.

### 1. Clone the repository

```bash
git clone https://github.com/bear-obscurus/Evidora.git
cd Evidora
```

### 2. Configure API keys

Copy the template and add your own keys:

```bash
cp website/.env.example website/.env
```

Open `website/.env` and replace the placeholders:

| Variable | Description | Get a key |
|---|---|---|
| `OLLAMA_URL` | URL to your Ollama instance (default works for Docker) | — |
| `PUBMED_API_KEY` | For PubMed queries (optional but recommended) | [NCBI API Key](https://ncbiinsights.ncbi.nlm.nih.gov/2017/11/02/new-api-keys-for-the-e-utilities/) |
| `PUBMED_EMAIL` | Contact email for PubMed API (recommended by NCBI) | — |
| `GOOGLE_FACTCHECK_API_KEY` | For ClaimReview search via European fact-checkers | [Google Fact Check Tools](https://console.cloud.google.com/apis/library/factchecktools.googleapis.com) |
| `CDS_API_KEY` | For Copernicus climate data (catalogue works without) | [Copernicus CDS](https://cds.climate.copernicus.eu/how-to-api) |
| `MISTRAL_API_KEY` | Use Mistral Cloud API instead of local Ollama (optional) | [Mistral Console](https://console.mistral.ai/api-keys) |
| `MISTRAL_MODEL` | Cloud model to use (default: `mistral-small-latest`) | — |
| `S2_API_KEY` | Semantic Scholar API key (optional, higher rate limits) | [Semantic Scholar API](https://www.semanticscholar.org/product/api#api-key) |
| `COMTRADE_API_KEY` | UN Comtrade — bilateral trade flows by HS chapter/country (optional, free tier needs key for stable rate limits) | [comtradedeveloper.un.org](https://comtradedeveloper.un.org/) — register, then subscribe to the free "Free APIs" plan |
| `OPENAQ_API_KEY` | OpenAQ v3 — air-quality measurements for 42 EU/AT/DE/CH cities (required, graceful skip if absent) | [OpenAQ Explorer](https://explore.openaq.org/) — register, generate API key |
| `GOOGLE_APPLICATION_CREDENTIALS` | Path to a Google Cloud service-account JSON for GDELT v2 GKG via BigQuery (optional, enables 100k+ news sources). Mount the JSON into the container as read-only at `/secrets/gdelt-key.json`. | [Google Cloud BigQuery Setup](https://cloud.google.com/bigquery/docs/authentication/service-account-file) — create a service account, grant `roles/bigquery.dataViewer` on `gdelt-bq.gdeltv2`, download key JSON |
| `IMPRESSUM_NAME` | Your name for the legal notice | — |
| `IMPRESSUM_EMAIL` | Contact email (displayed as text, no mailto link) | — |
| `IMPRESSUM_LOCATION` | Your location for the legal notice | — |
| `RATE_LIMIT` | Max requests per window per IP (default: `10`) | — |
| `RATE_WINDOW` | Rate limit window in seconds (default: `60`) | — |

> **Notes:**
> - **PubMed** works without an API key but with lower rate limits (3 instead of 10 requests/second). Without `GOOGLE_FACTCHECK_API_KEY`, the fact-checker search is skipped.
> - **MISTRAL_API_KEY** when set, Evidora uses the Mistral Cloud API (EU servers, Paris) instead of a local Ollama instance — no GPU required.
> - **UN Comtrade** without a key, the connector falls into anonymous-tier (heavily rate-limited, frequent 401s on bilateral multi-country queries). With a free key you get stable verdicts on bilateral trade flows.
> - **OpenAQ** without a key, the connector logs a warning and skips silently — air-quality claims are routed to other connectors (e.g. EEA via Eurostat).
> - **GDELT** without service-account credentials, the connector skips silently. With credentials, every check can hit ~100k+ news sources via the GDELT v2 Global Knowledge Graph (BigQuery, 7-day partition filter, ~10 GB scanned per query). Free BigQuery sandbox quota is 1 TB/month — Evidora's typical use stays well under that.
>
> **Docker note:** When you change `.env` values, restart with `docker compose up -d --force-recreate backend` — `docker compose restart` does NOT reload env-vars.

### 3. Start

```bash
cd website
docker compose up -d --build
```

The app will be available at:
- **Frontend:** [http://localhost:3000](http://localhost:3000)
- **Backend API:** [http://localhost:8000](http://localhost:8000)

> **Important:** The `.env` file is required. If you skip step 2, the backend will fail to connect to Ollama.
>
> **First startup:** The backend downloads SpaCy models (~500 MB), a multilingual Sentence Transformer (~120 MB), and prefetches DataCommons index data (~197 MB). The healthcheck allows up to 3 minutes for this process.

### 4. Stop

```bash
docker compose down
```

## Data Sources

Sources are grouped by domain. Each lives in its own service module
(`backend/services/`). The fan-out chooses sources per claim category
during analysis. For implementation patterns (live-API vs. static-first
topic vs. hybrid), see [ARCHITECTURE.md §2](ARCHITECTURE.md).

### Quality benchmarks

Evidora is tested with **transfer QA runs**: claims are written the way real users
phrase them (questions, colloquialisms, Austrian idiom, typos), expected verdicts
are fixed *in advance*, and every non-passing claim is re-run repeatedly to
separate genuine bugs from model variance. The headline number is therefore the
**raw first-run score**, not a post-fix figure.

| Run | Date | Raw score | Scope |
|---|---|---|---|
| 100-Claim Stress-Test | 2026-06-04 | 81.2% → **96.9%** after 3 fix sprints | 15 vulnerability clusters |
| 50-Claim Transfer-QA (B) | 2026-07-11 | 34/50 → all 16 findings fixed | numeric comparison/threshold patterns |
| 50-Claim Transfer-QA (C) | 2026-07-12 | 43/50 → all 7 findings fixed | cross-domain regression probes |
| 100-Claim Transfer-QA | 2026-07-26 | 70/100 → all 21 deterministic findings fixed (PRs #89–#103) | 22 problem classes, 44% regression probes |
| 50-Claim Transfer-QA (F) | 2026-09-25 | 43/50 | first run after the prompt rebuild |
| **98-Claim Transfer-QA (I)** | **2026-10-20** | **87/98 = 88 %** (8 genuine findings, 2 wrong expectations) | regression blocks A–E (46/50) + new work + fake-news block |
| **Phrasing-variant battery** | **2026-11-05** | **67 %** fact recall · **53 %** live-source recall | 1,300 variants × 10 phrasing dimensions — routing only, no verdicts |

The phrasing-variant battery takes the clean phrasing of 100 random curated facts and 30 live-source claims and rewrites each one ten ways: first person, worried question, hearsay, everyday word instead of the technical term, Austrian colloquial, phone typing, keyword fragment, conspiracy framing, irony, and embedded in a longer text. It then measures how often the source that the clean phrasing reaches is still reached. Robust today: longer texts (92 %) and typos (91 %). Weak: irony (29 %), everyday words (34 %) and Austrian colloquial (53 %; live sources 15 %). This is the baseline for the next round of routing work.

The 2026-07-26 run was deliberately weighted toward domains with little prior test
coverage, which is why the raw score is lower than earlier runs — that is where the
findings were. It surfaced, among others, a semantic-cache defect that returned the
**inverted verdict** for reversed comparison claims, and 15 genuine coverage gaps
that were closed with curated, source-verified facts. Each run's full report lives
in the project's document folder; durable engineering lessons are tracked in the
repository history.

**Inventory at a glance** (counted from the `main.py` fan-out dispatch, verified 2026-06-27; live/static/hybrid split re-verified 2026-09-05; dispatch, file and fact counts re-verified 2026-11-11):

| | Count |
|---|---|
| Distinct dispatched sources | **191** (191 dispatch points, 0 duplicates) |
| Live-API connectors | **107** |
| Static-first topic services | **78** (incl. 40 thematic `*_pack.json` packs with 485 facts) |
| Hybrid (static core + live refresh) | **6** |
| Connector service files | **191** of 239 `services/*.py` (48 are pipeline/helper modules, incl. `ratelimit.py`, `_claim_speicher.py`, `_url_status.py`, `_atomic.py`, `_fmt.py`, `_log_redaktion.py`, `_jahresfilter.py`, `_log_datei.py`, `_laender.py`, `_orte.py`, `_menge_gruppe.py`, `_gleiche_woerter.py`, `_skala.py`, `_flexion.py`, `_satzgrenzen.py`, `_notizen.py`, `_zeitreihe.py`, `_tippfehler.py`, `_englisch.py`, `_wortformen.py`, `_umlaut_plural.py`, `_ausfall.py`, `_mengenfrage.py`, `_zaehlweise.py`, `_modell_katalog.py`, `_meisten_satz.py`) |

### Live-API Connectors (107 wired into the fan-out)

| Domain | Sources |
|---|---|
| **Science & medicine** | PubMed, Cochrane (via PubMed), Europe PMC, OpenAlex, Semantic Scholar, ClinicalTrials.gov, Retraction Watch, bioRxiv / medRxiv, NIH MedlinePlus, NCBI ClinVar, Crossref REST, arXiv Atom (preprints), **ERIC** (1.6M IES education research), **AHRQ** (US Evidence-based Practice Centers), **USPSTF** (preventive services Grade A–I), **AI Incident Database** (3.500+ documented AI harms) |
| **Health authorities** | WHO GHO, WHO Europe (HFA), EMA, EFSA, ECDC, RKI SurvStat, OECD Health, BASG, CDC Newsroom, CDC Open Data, **openFDA** (FDA drug labels + FAERS + recalls), **MITRE ATT&CK** (threat actor TTPs) |
| **Climate & environment** | NASA GISS, Berkeley Earth, Copernicus CDS, EEA, **Copernicus CAMS** (atmosphere monitoring), **ECMWF ERA5** (climate reanalysis), **NOAA NCEI** (climate data online), GeoSphere AT, **GeoSphere SPARTACUS** (1km AT climate grid), **UBA Österreich** (Austrian GHG inventory), **Global Carbon Budget** (annual CO2 budget), **EDGAR JRC** (EU emissions database), **IRENA** (renewable energy, 200+ countries), Skeptical Science, Energy-Charts, OurWorldInData, OpenAQ v3 |
| **Economy & finance** | Eurostat (incl. **Housing Cost Overburden** extension), OECD (PISA + SDMX), **OECD SDMX Multi-Domain** (TALIS + SOCX + Family + Housing), World Bank, ECB, OeNB, Statistik Austria, WIFO + IHS, UN Comtrade, **DBnomics** (50k+ aggregator), **BIS** (international banking), **WITS** (World Bank tariffs + trade agreements), **WGI** (Worldwide Governance Indicators) |
| **Democracy & rule of law** | V-Dem v16, Freedom House FIW 2024, Transparency CPI, RSF, IDEA, SIPRI, **BTI** (Bertelsmann Transformation Index), **WJP Rule of Law Index** (143 countries × 8 factors), **Constitute Project** (constitutional texts worldwide), Parlament.gv.at, BMI Wahlen + Volksbegehren, MedienTransparenz, Wikidata SPARQL |
| **Justice & courts** | RIS (Austrian legal), EuGH + EGMR (EU & ECHR), VfGH + VwGH (Austrian high courts), **EDPB** (EU data protection guidelines) |
| **Cybersecurity & data protection** | **NIST NVD** (CVE database + CVSS), **MITRE ATT&CK**, **Mozilla HTTP Observatory** (web security headers), **EDPB** |
| **Migration & displacement** | UNHCR, Frontex |
| **Culture & geography** | Wikipedia, Wikidata SPARQL, **OSM Nominatim** (global gazetteer), **DOAB** (70k+ OA books), **Europeana** (50M EU cultural heritage), **UNECE Transport** (56 countries), **UNESCO World Heritage** (1.200+ sites), **UNESCO UIS** (4k+ education/SDG-4 indicators), **ÖAW EPUB.OEAW** (Austrian Academy research, OAI-PMH), **ESPON** (EU territorial indicators) |
| **Wildlife & nature** | **IUCN Red List** (species conservation status), **CITES Species+** (international wildlife trade) |
| **Accessibility** | **WCAG 2.2** (W3C maschinenlesbar via JSON + ACT-Rules), **WebAIM Million** (annual Top-1M accessibility audit) |
| **Religion (statistical)** | **ARDA** (Association of Religion Data Archives, global) |
| **Fact-checker databases** | GADMO (APA + Correctiv), Google Fact Check API, DataCommons ClaimReview, EUvsDisinfo, Mimikama, AT-Faktencheck-RSS, Snopes, Full Fact, Bellingcat, FactCheck.org |
| **News & encyclopedia** | GDELT v2 GKG via BigQuery (100k+ sources worldwide), Wikipedia |
| **Archive** | Wayback Machine CDX (Internet Archive) |
| **Crypto/DeFi (niche)** | **DeFiLlama** (350+ chains, 5.000+ protocols) |

*Additional in-development / refinement-pending sources (currently in pipeline but selectively triggering): OSV.dev, FAOSTAT, Getty Vocabularies, IMF, ILOSTAT, FRED, GeoNames, DPLA, UCDP, Polity 5, ParlGov, WID.world, EBA Risk Dashboard, NBER, CARA, IDMC, OeNB SDMX, CEPII BACI. Refinement targets are tracked in the project's internal notes and in the connector round-trip audits (see the PR history for `test_worldbank_indicators`, `test_dbnomics_providers`, `test_oecd_pinned_keys`).*

### Static-First Topic Packs (40 thematic packs, 485 facts — part of 78 static-first services)

Each pack is a `data/*.json` file with deterministic substring + composite triggers, matched against the user's original wording. Packs run exact-only: the cosine backup trigger is off for them since July 2026. The pattern is documented in [ARCHITECTURE.md §3](ARCHITECTURE.md).

| Domain | Packs |
|---|---|
| **Austria/DACH baseline** | AT Factbook (18), DACH Factbook (11), BKA PKS (police crime statistics) |
| **Education & social** | Bildung DACH, Schule, Sozialstaat (13 AT-specific topics: Mindestsicherung, Pension, Familienbeihilfe, Pflegegeld, GuKG, etc.), Inklusion (12 topics: autism/ADHD/Down syndrome/IQ/inclusion/care home AT/ICF/UN-CRPD/ABA therapy/HSP/accessibility/special school) |
| **Housing & mobility** | Wohnen AT (14 topics: rent regulation, vacancy, social housing, Berlin Mietendeckel, AirBnB, Eigentumsquote, etc.), Mobilität (14 topics: ADAC/ICCT/ÖBB/DB/UBA, EV myths, AFIR, Autobahn-Tempo) |
| **Health & medicine** | Onkologie, Mental-Health, Substanzen, Reproduktions-Medizin, Lebensmittel-Sicherheit, Verkehrssicherheit |
| **Politics & society** | Migrations-Konsens, Gleichstellung, Religionsgemeinschaften, Wirtschaftspolitik, Demokratie (12 topics: Wahlbeteiligung/Briefwahl/V-Dem/CPI/RSF), Welthandel (12 topics: Lieferketten, TRIPS, Brexit, Sanctions, IRA), Sicherheitspolitik (12 topics: AT-Neutralität BVG 1955/Wehrpflicht/NATO/PESCO/Drohnen/Atomwaffen/Bundesheer/Sky Shield/Krim-Donbas-Völkerrecht/Cyber/Hybrid) |
| **Markets & infrastructure** | Geldanlage, Finanzen, Energy-Charts AT, Cybersecurity, Datenschutz (12 topics: EuGH/BVerfG/AT-VfGH/NOYB/EFF), Arbeitsmarkt (17 topics: Mindestlohn/Card-Krueger/Bloom/Lalive, Geringfügigkeitsgrenze, Reallöhne), Landwirtschaft (13 topics: GVO/EFSA/Bio/Glyphosat/IARC) |
| **Special** | Tierhaltung, Digital-Familie, Alltags-Mythen, EU-Courts, AT-Courts, Education-DACH, Tech/KI |

To contribute a new topic, follow the anatomy in [ARCHITECTURE.md §3.5](ARCHITECTURE.md).

## Security

- **Input sanitization** — Unicode NFC normalization, control character stripping, whitespace collapsing, 500-character limit
- **OData injection prevention** — User input is sanitized before inclusion in OData filter queries (WHO API)
- **Prompt injection defense** — Claims are wrapped in `<claim>` XML delimiters; LLM system prompts explicitly instruct to ignore embedded instructions
- **Rate limiting** — Configurable per-client limit (default: 10 requests/60 s). It is keyed on `X-Real-IP`, set by the trusted host nginx; the client-controlled `X-Forwarded-For` is ignored. The table holds an HMAC of the address with a per-process key, never the address itself, and every entry is dropped at most 90 s after the last request
- **No traceback leaking** — Error responses return generic messages; full tracebacks are logged server-side only
- **Log redaction** — Every log line passes a redaction filter: words of the claim and of the search terms derived from it are blacked out, request URLs included. Web-server access logs carry no IP address. The privacy statement's numbers are pinned to the code by `tests/test_datenschutz_exakt.py`

## Project Structure

```
Evidora/
├── website/
│   ├── .env                       # Your API keys (not committed!)
│   ├── .env.example
│   ├── docker-compose.yml         # backend + frontend (+ one-shot "wartung" tool container)
│   ├── deploy.sh                  # The only way to deploy to production
│   ├── crontab.prod               # Canonical production crontab (11 jobs)
│   ├── run_evidora_tool.sh        # Runs a tool in the one-shot container (used by cron)
│   ├── backend/
│   │   ├── main.py                # FastAPI entry point + SSE pipeline
│   │   ├── Dockerfile
│   │   ├── requirements.txt
│   │   ├── pytest.ini
│   │   ├── tests/                 # 241 test files (CI runs the 239 model-free ones)
│   │   ├── data/                  # Curated data for static-first services
│   │   │   │                      #   (63 JSON files with facts, 40 of them *_pack.json)
│   │   │   ├── pisa_2022.csv      # OECD PISA scores
│   │   │   ├── housing_at.json    # OeNB + Statistik Austria wohnen
│   │   │   ├── …_pack.json        # 40 thematic packs
│   │   ├── services/              # 239 modules: 191 sources + 48 pipeline helpers
│   │   │   ├── _topic_match.py    # Shared trigger logic for all static-first facts
│   │   │   ├── _tippfehler.py · _englisch.py  # Typo-tolerant + English-glossary trigger passes
│   │   │   ├── _reranker_backup.py # Cosine fallback trigger (12 services only)
│   │   │   ├── _struct_marker.py  # STRUKTURELL-FALSCH markers on curated myths
│   │   │   ├── _log_redaktion.py  # Redacts claim words from every log line
│   │   │   ├── _log_datei.py      # 30-day rotating backend log file
│   │   │   ├── ratelimit.py       # HMAC-keyed rate limiter, no IPs held
│   │   │   ├── _claim_speicher.py # Drops claim text from memory after at most 30 min
│   │   │   ├── verdict_postprocess.py # Override cascade after synthesis
│   │   │   ├── verdict_cache.py   # Semantic verdict cache: same content words in the same order
│   │   │   ├── _static_cache.py   # mtime-aware hot-reload for data/*.json
│   │   │   ├── _eurostat_live.py  # Generic Eurostat SDMX connector
│   │   │   ├── claim_analyzer.py  # LLM claim analysis
│   │   │   ├── ner.py             # SpaCy NER (GPE/DATE/ORG)
│   │   │   ├── reranker.py        # Sentence-Transformers reranking
│   │   │   ├── synthesizer.py     # LLM synthesis + verdict-consistency
│   │   │   ├── cache.py           # In-memory response cache
│   │   │   ├── ollama.py          # Ollama/Mistral API client
│   │   │   ├── data_updater.py    # Background data refresh
│   │   │   ├── pubmed.py · who.py · ema.py · efsa.py · ecdc.py
│   │   │   ├── eurostat.py · eea.py · ecb.py · unhcr.py · oecd.py
│   │   │   ├── openalex.py · europe_pmc.py · semantic_scholar.py
│   │   │   ├── clinicaltrials.py · cochrane.py · worldbank.py
│   │   │   ├── statistik_austria.py · biorxiv.py · retraction_watch.py
│   │   │   ├── basg.py · oenb.py · geosphere.py · copernicus.py
│   │   │   ├── gadmo.py · claimreview.py · datacommons.py
│   │   │   ├── euvsdisinfo.py · mimikama.py · at_faktencheck_rss.py
│   │   │   ├── eu_courts.py · eu_crime.py · at_courts.py · ris.py
│   │   │   ├── housing_at.py · transport_at.py · education_dach.py
│   │   │   ├── oecd_health.py · rki_surveillance.py · energy_safety.py
│   │   │   ├── energy_charts.py · medientransparenz.py · frontex.py
│   │   │   ├── wahlen.py · volksbegehren.py · abstimmungen.py
│   │   │   ├── parlament_at.py · transparency.py · vdem.py · rsf.py
│   │   │   ├── sipri.py · idea.py · pks.py · wifo_ihs.py
│   │   │   └── at_factbook.py · dach_factbook.py
│   │   └── tools/
│   │       ├── weekly_phrasing_check.py   # Cron: Sun 03:00
│   │       ├── data_freshness_check.py    # Cron: Mon 04:00
│   │       ├── canary_check.py            # Cron: daily — one real claim end to end
│   │       ├── modell_wachhund.py         # Cron: daily — is our model still in the catalog?
│   │       ├── stress_test.py             # Claim-set runner (see below)
│   │       └── retrieval_census.py        # Which sources answered which claim
│   └── frontend/
│       ├── nginx.conf             # Access log without IP addresses
│       ├── index.html · style.css · app.js
│       ├── i18n.js                # DE/EN translations incl. the privacy statement
│       └── favicon.svg
├── ARCHITECTURE.md                # Developer-facing architecture doc
├── CONTRIBUTING.md                # Workflow, tests, rules for new sources
├── README.md                      # This file
├── .gitignore
└── LICENSE                        # MIT License
```

## How It Works

1. **Claim Analysis** — The LLM analyzes the input claim (wrapped in `<claim>` delimiters for injection safety), extracts keywords, determines the category, and generates optimized search queries
2. **NER Enrichment** — SpaCy (de_core_news_lg + en_core_web_sm) adds deterministic GPE/DATE/ORG entities to supplement LLM extraction
3. **Source Querying** — Relevant sources are queried in parallel based on the claim's category (e.g., health → PubMed + Cochrane + Europe PMC + ClinicalTrials.gov + Semantic Scholar + WHO + WHO Europe + EMA + ECDC; migration → Eurostat + UNHCR; economy → Eurostat + ECB; education/gender → OECD PISA + SDMX; Austrian claims → Statistik Austria VPI/health/mortality)
4. **Semantic Reranking** — Sentence Transformers (multilingual MiniLM) rerank results by semantic similarity to the original claim
5. **Cross-Validation** — Results from primary sources (scientific databases) are weighted higher than secondary sources (fact-checkers)
6. **Synthesis** — The LLM evaluates all evidence and produces a verdict (true/mostly true/mixed/mostly false/false/unverifiable) with confidence score
7. **Multi-Dimensional Context** — Data sources with one-metric bias risk (energy safety, PISA, CO₂, migration, GDP) automatically inject methodological caveats so the LLM cannot produce a misleading single-dimension verdict
8. **Claim Guards** — Superlative claims ("highest", "most") require multi-country data; record claims ("all-time low") are checked against historical min/max; present-tense claims are compared to the latest data point
9. **5-Layer Verdict Consistency** — L1 Prompt rules, L2 STRUKTURELL-FALSCH override (in shadow mode since 2026-11-04: it still decides and logs, but no longer changes the verdict — it helped in none of 69 myth runs and overturned correct verdicts five times), L3 Relevance guard (topic-mismatch prevention), L4 Factual-Content Consistency (4-tier verdict detection with 6 content patterns: superlative, record-year, competence-ruling, medical-denial, trend-"kaum", conspiracy-vocabulary), L5 Domain guards (election prediction, Wikipedia-normative-term, AMS/ILO dual-methodology)
10. **Hallucination Filter** — All evidence URLs are verified against actual source results; fabricated references are removed
11. **Caching** — API responses are cached in-memory (30 min TTL); a semantic verdict cache short-circuits repeat claims that use the same content words in the same order

## Tech Stack

- **Backend:** Python 3.12, FastAPI, SSE streaming
- **Frontend:** Vanilla JS, CSS (no frameworks)
- **LLM:** Mistral Cloud API (EU servers, Paris; production: `mistral-medium-latest`, code default `mistral-small-latest`) or Mistral 7B via Ollama for local development
- **NLP:** SpaCy (de_core_news_lg + en_core_web_sm) for named entity recognition
- **ML:** Sentence Transformers (multilingual MiniLM) for semantic reranking *and* a backup-trigger fallback for static-first topic services
- **Deployment:** Docker Compose (backend + nginx) on a single Hetzner host

## Documentation

- **[ARCHITECTURE.md](ARCHITECTURE.md)** — How the pipeline works, how
  to add a new data source, the static-first topic-service pattern,
  hot-reload, the cron-jobs that catch phrasing drift and stale data,
  and the stress-test methodology
- **[CONTRIBUTING.md](CONTRIBUTING.md)** — Branching workflow, commit
  style, testing requirements, how to add a new data source step by
  step, what NOT to commit
- **[README.md](README.md)** — This file (installation + features)
- **[CLAUDE.md](CLAUDE.md)** — Working rules for AI-assisted development in
  this repo (German): hard rules, code rules, measurement standard. Skills
  for deploy and measurement live in `.claude/skills/`

## Stress-testing

In addition to the unit tests in `website/backend/tests/`, Evidora ships
a stress-test runner that fires curated claim sets at the backend and
reports verdict-match plus expected-source coverage:

```bash
cd website/backend

# Run an existing claim set against the live site
python3 tools/stress_test.py --claims tools/stress_tests/esoterik.json

# Or against a local backend
python3 tools/stress_test.py --claims tools/stress_tests/lehrer.json \
    --url http://localhost:8000 --concurrency 2
```

Bundled claim sets live under `tools/stress_tests/`. Methodology
(four measurement points: verdict-match, source-match, trigger gaps,
hot-reload) is documented in [ARCHITECTURE.md §4.4](ARCHITECTURE.md).
Cumulative result up to July 2026 across 58+ stress-test PDFs, **1100+ curated claims**:
aggregate verdict-match consistently above 90 % on the cluster-style tests (100-claim test 2026-06-04: 93/96 = 96.9 %); the tougher transfer-QA format (QA50B–QA50I, July–October 2026) scores lower on first run by design — see [Quality benchmarks](#quality-benchmarks). Per-pack stress-tests live in `tools/pdf_meta/`. The 100-claim test covers 15 vulnerability clusters: inversions, negation-blindness, temporal claims, category errors, political guardrails, reflexive-unverifiable, record claims, conditionals, AMS/ILO methodology, multi-dimensional comparisons, conspiracy theories, post-cutoff events, medical nuance, AT migration, and climate edge-cases.

A latency profiler complements this:

```bash
python3 tools/profile_latency.py
```

reports per-stage durations (analyze / search / synth) so the
bottleneck is always known.

## Testing

```bash
cd website/backend

# Unit tests (no backend needed, instant)
python3 -m pytest tests/test_unit.py tests/test_topic_match.py -v

# Source API tests (needs network, no LLM)
python3 -m pytest tests/test_sources.py -v --timeout=60

# Integration tests (needs running backend + LLM)
python3 -m pytest tests/test_integration.py -v --timeout=180

# All tests except integration (needs SpaCy + sentence-transformers)
python3 -m pytest tests/ --ignore=tests/test_integration.py
```

CI (`.github/workflows/test.yml`) runs two required checks on every pull
request: `light-unit-tests` — an explicit list of 239 model-free test files
(no SpaCy, no network, a few seconds) — and `check-new-urls`, which fails
on newly added source links that return 404/410. Stress-test methodology:
see [Stress-testing](#stress-testing) above and
[ARCHITECTURE.md §4.4](ARCHITECTURE.md).

## Troubleshooting

| Problem | Solution |
|---|---|
| `Connection refused` to Ollama | Make sure Ollama is running and listening on `0.0.0.0:11434` (see step 0) |
| `host.docker.internal` not resolving (Linux) | Requires Docker 20.10+. The `extra_hosts` entry in docker-compose.yml handles this automatically. |
| Port 3000/8000 already in use | Stop the conflicting service, or change ports in `docker-compose.yml` (e.g., `"3001:80"`) |
| Backend crashes on startup | Check that `website/.env` exists (`cp .env.example .env`) |
| Backend unhealthy on first start | First startup downloads models (~800 MB total). The healthcheck allows 3 minutes — wait and retry. |
| LLM responses are slow | Mistral 7B needs ~6 GB RAM. Close other memory-heavy applications. |
| `Rate limit exceeded` (429) | Default: 10 requests per 60 seconds per IP. Adjust via `RATE_LIMIT` and `RATE_WINDOW` in `.env` |
| `API credits exhausted` | Mistral Cloud API has no remaining credits. Top up at [Mistral Console](https://console.mistral.ai/) |

## License

[MIT](LICENSE)
