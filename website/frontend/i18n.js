const TRANSLATIONS = {
    de: {
        // Meta
        page_title: "Evidora.eu — Faktencheck",
        tagline: "Europäischer Faktencheck gegen Fake-News",

        // Search
        placeholder: 'Behauptung eingeben, z.B. "Impfungen verursachen Autismus"',
        search_btn: "Faktencheck",
        hint_health: "Gesundheit",
        hint_climate: "Klima",
        hint_economy: "Wirtschaft",
        hint_education: "Bildung",
        hint_migration: "Migration",
        hint_gender: "Gleichstellung",
        // Clickable example claims for the home page.
        // Pool of 16 — ``app.js`` picks 8 at random per page-load, so each
        // visit shows a different mix. Mix abdeckt: Wissenschaft (4),
        // Klima/Energie (3), Bildung (2), Esoterik (3), AT-Boulevard (3),
        // Justiz (1) — alle in den 10 Stress-Tests verifiziert.
        examples_label: "Oder gleich ausprobieren:",
        example_claims: [
            { icon: "💉", text: "Impfungen verursachen Autismus." },
            { icon: "🌡️", text: "2024 war das wärmste Jahr in Wien seit Beginn der Aufzeichnungen." },
            { icon: "🚆", text: "Die ÖBB sind im DACH-Vergleich pünktlicher als die Deutsche Bahn." },
            { icon: "🏫", text: "In Österreich gibt es einen flächendeckenden Lehrermangel." },
            { icon: "🏠", text: "Wohnen ist in Österreich seit 2010 unleistbar geworden." },
            { icon: "⚖️", text: "Schrems II macht alle US-Cloud-Dienste in Europa illegal." },
            { icon: "📰", text: "Die Krone bekommt am meisten Inserate von der öffentlichen Hand." },
            { icon: "📡", text: "Krebs wird hauptsächlich durch Handy-Strahlung verursacht." },
            { icon: "✨", text: "Heilsteine wie Rosenquarz haben heilende Energien." },
            { icon: "🌙", text: "Der Vollmond beeinflusst den Schlaf der Menschen nachweislich." },
            { icon: "🔮", text: "Astrologie kann den Charakter eines Menschen vorhersagen." },
            { icon: "⚛️", text: "Atomkraft ist gemessen an Toten pro Terawattstunde die sicherste Stromquelle." },
            { icon: "🌳", text: "Die CO₂-Emissionen Österreichs sind seit 2010 deutlich gesunken." },
            { icon: "🚭", text: "E-Zigaretten sind völlig harmlos für Jugendliche." },
            { icon: "📚", text: "Sitzenbleiben hilft Schülern nachweislich beim Lernen." },
            { icon: "🤖", text: "ChatGPT macht Schüler dumm und ruiniert ihre Schreibkompetenz." },
        ],
        beta_notice: "Dieses Projekt befindet sich in aktiver Entwicklung.",
        beta_notice_online: "Dieses Projekt befindet sich in aktiver Entwicklung. Die KI-Analyse dieser Online-Version erfolgt über die Mistral Cloud API (EU-Server, Paris).",

        // Loading
        loading_analyze: "Analysiere Behauptung...",
        loading_search: "Durchsuche Quellen...",
        loading_synthesize: "Erstelle Bewertung...",
        step_analyze: "Claim-Analyse",
        step_search: "Quellen durchsuchen",
        step_synthesize: "Ergebnis erstellen",

        // Verdicts
        verdict_true: "Wahr",
        verdict_mostly_true: "Größtenteils wahr",
        verdict_mixed: "Gemischt",
        verdict_mostly_false: "Größtenteils falsch",
        verdict_false: "Falsch",
        verdict_unverifiable: "Nicht überprüfbar",

        // Source coverage
        source_coverage: "Quellenabdeckung:",
        source_coverage_detail: "{with} von {total} Quellen lieferten Ergebnisse",
        source_coverage_low: "Geringe Quellenabdeckung — Bewertung basiert auf wenigen Quellen. Ergebnis mit Vorsicht interpretieren.",
        source_coverage_single: "Nur eine einzige Quelle hat Ergebnisse geliefert. Die Bewertung ist daher wenig belastbar.",
        source_coverage_none: "Keine Quelle hat Ergebnisse geliefert. Die Behauptung konnte nicht überprüft werden.",
        source_pack_tooltip: "Kuratierter Konsens-Pack — methodisch geprüfte Top-Quellen (Behörden, Cochrane-Reviews, peer-reviewed Studien)",
        source_live_tooltip: "Live-API-Treffer — aktuelle Online-Suche in dieser Quelle",
        source_miss_tooltip: "Quelle wurde befragt, lieferte aber keine relevanten Ergebnisse",
        source_pack_label: "Kuratiert",
        confidence_pack_boost: "{packs} kuratierte Konsens-Quelle(n) gefunden — erhöhte methodische Sicherheit.",

        // Evidence
        confidence: "Konfidenz:",
        confidence_tooltip: "Die Konfidenz gibt an, wie sicher das KI-Modell bei seiner Einschätzung ist — basierend auf objektiver Quellen-Stärke. Sehr hoch (≥95%): 5+ peer-reviewed Top-Quellen übereinstimmend. Hoch (85-94%): 3-5 starke Quellen. Mittel (70-84%): 1-2 starke Quellen oder methodische Uneinigkeit (z.B. IARC vs EFSA bei Glyphosat). Begrenzt (50-69%): widersprüchliche Befunde, Verdict oft 'mixed'. Niedrig (<50%): wenig Evidenz, Verdict oft 'unverifiable'. Die Konfidenz wird zusätzlich basierend auf der Quellen-Anzahl und Evidenz-Stärke gecappt, um LLM-Übersicherheit auszugleichen.",
        evidence_title: "Evidenz",
        strength_strong: "Stark",
        strength_moderate: "Mittel",
        strength_weak: "Schwach",
        sources_title: "Quellen im Detail",
        source_fallback: "Quelle",
        link_tot: "Link nicht mehr abrufbar",

        // Error
        error_title: "Fehler",
        error_retry: "Erneut versuchen",
        error_server: "Server-Fehler",
        error_claim_too_short: "Behauptung zu kurz — bitte mindestens 2 Wörter eingeben.",
        error_claim_too_long: "Behauptung zu lang — maximal 500 Zeichen erlaubt.",
        chars_remaining: "Zeichen verbleibend",
        tips_btn: "Tipps",
        tips_motto: "\u201eWas sich überhaupt sagen lässt, lässt sich klar sagen.\u201c — Wittgenstein",
        tips_1: "<strong>Konkret statt vage:</strong> \u201eImpfungen sind gefährlich\u201c → \u201emRNA-Impfstoffe erhöhen das Herzinfarktrisiko\u201c",
        tips_2: "<strong>Zahlen & Zeitraum nennen:</strong> \u201eDie Inflation ist hoch\u201c → \u201eDie Inflation in der EU lag 2024 über 5\u202f%\u201c",
        tips_3: "<strong>Eine Behauptung pro Check:</strong> Nicht mehrere Aussagen in einem Satz kombinieren.",
        tips_4: "<strong>Quelle weglassen:</strong> \u201eLaut Twitter sind ...\u201c → einfach die Behauptung selbst eingeben.",
        claim_display_label: "Geprüfte Behauptung",
        error_rate_limit: "Zu viele Anfragen. Bitte warte einen Moment.",
        error_empty: "Behauptung darf nicht leer sein.",
        error_credits_exhausted: "Der KI-Dienst ist vorübergehend nicht verfügbar (API-Guthaben aufgebraucht). Bitte versuche es später erneut.",

        // Disclaimer
        disclaimer_default: "Dies ist eine automatische Überprüfung und ersetzt keine professionelle Faktencheck-Redaktion.",

        // Actions
        btn_export_pdf: "Als PDF speichern",
        btn_share: "Link kopieren",
        share_copied: "Link kopiert!",
        // Toast messages (Frontend-Polish C)
        toast_pdf: "PDF wird vorbereitet …",
        toast_link_copied: "Link in die Zwischenablage kopiert.",
        toast_link_failed: "Link konnte nicht kopiert werden.",
        toast_mail_opened: "E-Mail-Programm wird geöffnet.",
        btn_report: "Ergebnis melden",
        report_subject: "Fehlerhaftes Ergebnis",
        report_claim: "Behauptung",
        report_verdict: "Bewertung",
        report_summary: "Zusammenfassung",
        report_reason: "Was ist falsch am Ergebnis? (bitte beschreiben)",
        dev_notice: "Dieses Projekt befindet sich in aktiver Entwicklung. Die KI-Analyse dieser Online-Version erfolgt über die Mistral Cloud API (EU-Server, Paris).",

        // Search history
        history_title: "Letzte Checks",
        history_clear: "Verlauf löschen",

        // Footer
        footer_main: "Evidora.eu — Europäischer Faktencheck",
        footer_note: "Automatische Überprüfung — ersetzt keine professionelle Faktencheck-Redaktion",
        footer_opensource: "Open Source auf GitHub",
        privacy_link: "Datenschutz",
        imprint_link: "Impressum",
        sources_link: "Quellen",
        disclaimer_link: "Haftungsausschluss",
        sources_html: `
            <h2>Quellen</h2>
            <p>Evidora prüft Behauptungen anhand folgender wissenschaftlicher Datenbanken und offizieller Quellen:</p>
            <h3>Wissenschaftliche Datenbanken</h3>
            <ul>
                <li><a href="https://pubmed.ncbi.nlm.nih.gov/" target="_blank" rel="noopener">PubMed</a> — Biomedizinische Literatur (NIH/NLM)</li>
                <li><a href="https://www.cochranelibrary.com/" target="_blank" rel="noopener">Cochrane Library</a> — Systematische Reviews & Meta-Analysen</li>
                <li><a href="https://europepmc.org/" target="_blank" rel="noopener">Europe PMC</a> — Europäische biomedizinische Literatur</li>
                <li><a href="https://www.semanticscholar.org/" target="_blank" rel="noopener">Semantic Scholar</a> — KI-gestützte Literaturdatenbank (Allen Institute)</li>
                <li><a href="https://openalex.org/" target="_blank" rel="noopener">OpenAlex</a> — Offener Katalog wissenschaftlicher Arbeiten</li>
                <li><a href="https://clinicaltrials.gov/" target="_blank" rel="noopener">ClinicalTrials.gov</a> — Register klinischer Studien (NIH)</li>
            </ul>
            <h3>Offizielle Institutionen</h3>
            <ul>
                <li><a href="https://www.who.int/data/gho" target="_blank" rel="noopener">WHO</a> — Weltgesundheitsorganisation</li>
                <li><a href="https://gateway.euro.who.int/en/hfa-explorer/" target="_blank" rel="noopener">WHO Europe (HFA)</a> — Health for All Explorer</li>
                <li><a href="https://www.ema.europa.eu/" target="_blank" rel="noopener">EMA</a> — Europäische Arzneimittel-Agentur</li>
                <li><a href="https://www.efsa.europa.eu/" target="_blank" rel="noopener">EFSA</a> — Europäische Behörde für Lebensmittelsicherheit</li>
                <li><a href="https://www.ecdc.europa.eu/" target="_blank" rel="noopener">ECDC</a> — Europäisches Zentrum für Krankheitsprävention</li>
                <li><a href="https://ec.europa.eu/eurostat" target="_blank" rel="noopener">Eurostat</a> — Statistisches Amt der EU</li>
                <li><a href="https://www.ecb.europa.eu/" target="_blank" rel="noopener">EZB</a> — Europäische Zentralbank</li>
                <li><a href="https://www.eea.europa.eu/" target="_blank" rel="noopener">EEA</a> — Europäische Umweltagentur</li>
                <li><a href="https://www.copernicus.eu/" target="_blank" rel="noopener">Copernicus</a> — EU-Erdbeobachtungsprogramm</li>
                <li><a href="https://www.oecd.org/" target="_blank" rel="noopener">OECD</a> — Organisation für wirtschaftliche Zusammenarbeit</li>
                <li><a href="https://www.unhcr.org/" target="_blank" rel="noopener">UNHCR</a> — UN-Flüchtlingshilfswerk</li>
                <li><a href="https://data.worldbank.org/" target="_blank" rel="noopener">World Bank</a> — Weltbank Open Data</li>
                <li><a href="https://ourworldindata.org/" target="_blank" rel="noopener">OWID</a> — Our World in Data</li>
                <li><a href="https://data.statistik.gv.at/" target="_blank" rel="noopener">Statistik Austria</a> — Österreichische amtliche Statistiken (OGD)</li>
                <li><a href="https://data.hub.geosphere.at/" target="_blank" rel="noopener">GeoSphere Austria</a> — Klima-Stationsdaten (klima-v2-1y)</li>
                <li><a href="https://www.basg.gv.at/" target="_blank" rel="noopener">BASG</a> — Bundesamt für Sicherheit im Gesundheitswesen (AT-Arzneimittelwarnungen)</li>
                <li><a href="https://www.ris.bka.gv.at/" target="_blank" rel="noopener">RIS</a> — Rechtsinformationssystem des Bundes (Bundesgesetzblatt)</li>
                <li><a href="https://www.bmi.gv.at/411/start.aspx" target="_blank" rel="noopener">BMI Volksbegehren</a> — alle bundesweiten Volksbegehren der zweiten Republik</li>
                <li><a href="https://www.bmi.gv.at/412/start.aspx" target="_blank" rel="noopener">BMI Wahlen</a> — Bundesergebnisse aller Nationalrats-, Bundespräsidenten- und Europawahlen</li>
                <li><a href="https://www.parlament.gv.at/recherchieren/open-data/" target="_blank" rel="noopener">Parlament Abstimmungen</a> — Klub-Abstimmungsverhalten zu Nationalrats-Beschlüssen seit 2017</li>
                <li><strong>AT Factbook</strong> — kuratierte AT-Faktoide aus offiziellen Berichten (Bildungsdirektion Wien, BMF Förderungsbericht, Statistik Austria, Sozialministerium, E-Control)</li>
                <li><a href="https://www.bundeskriminalamt.at/" target="_blank" rel="noopener">BKA PKS</a> — Polizeiliche Kriminalstatistik + Lagebericht Suchtmittel</li>
                <li><strong>DACH Factbook</strong> — kuratierte DE-/CH-Faktoide für Boulevard-Falschmeldungen (BAMF Asyl, Bürgergeld, Heizungsgesetz, AHV, CORRECTIV-/IPCC-Counter)</li>
                <li><a href="https://v-dem.net/" target="_blank" rel="noopener">V-Dem</a> — Varieties of Democracy (Universität Göteborg)</li>
                <li><a href="https://www.transparency.org/en/cpi" target="_blank" rel="noopener">Transparency International</a> — Corruption Perceptions Index</li>
                <li><a href="https://rsf.org/en/index" target="_blank" rel="noopener">Reporter ohne Grenzen (RSF)</a> — World Press Freedom Index</li>
                <li><a href="https://www.sipri.org/databases/milex" target="_blank" rel="noopener">SIPRI</a> — Military Expenditure Database</li>
                <li><a href="https://www.idea.int/data-tools/data/voter-turnout-database" target="_blank" rel="noopener">International IDEA</a> — Voter Turnout Database (Wahlbeteiligung)</li>
                <li><a href="https://www.parlament.gv.at/recherchieren/open-data/" target="_blank" rel="noopener">Parlament.gv.at</a> — Österreichisches Parlament Open Data (Nationalrats-Klubstärken)</li>
            </ul>
            <h3>Erweiterte Live-API-Quellen (2026)</h3>
            <p style="font-size: 0.9rem; color: #6b7280;">2026 wurden zusätzliche Live-API-Quellen integriert (aus dem Metastudien-Quellen-Inventar): 54 verifizierte production-ready Live-API-Connectors — nachfolgend vollständig aufgelistet.</p>
            <ul>
                <li><a href="https://db.nomics.world/" target="_blank" rel="noopener">DBnomics</a> — Meta-Aggregator für 50.000+ Wirtschafts-Zeitreihen von ECB, IMF, OECD, BIS, World Bank, FRED, OeNB, CEPII, INSEE etc. (AGPL/ODbL)</li>
                <li><a href="https://nvd.nist.gov/" target="_blank" rel="noopener">NIST NVD</a> — US National Vulnerability Database: 351k+ CVEs mit CVSS-Scores + CISA KEV-Status (Public Domain)</li>
                <li><a href="https://eric.ed.gov/" target="_blank" rel="noopener">ERIC</a> — Education Resources Information Center: 1,6 Mio. peer-reviewed Bildungs-Forschungs-Records seit 1966 (US-IES, Public Domain)</li>
                <li><a href="https://www.doabooks.org/" target="_blank" rel="noopener">DOAB</a> — Directory of Open Access Books: 70.000+ peer-reviewed OA-Bücher von 600+ Verlagen, Schwerpunkt Geistes-/Sozialwissenschaften</li>
                <li><a href="https://attack.mitre.org/" target="_blank" rel="noopener">MITRE ATT&CK</a> — globaler Standard für Adversary-Tactics/Techniques/Procedures (TTPs) + APT-Gruppen-Attribution (royalty-free)</li>
                <li><a href="https://incidentdatabase.ai/" target="_blank" rel="noopener">AI Incident Database</a> — 3.500+ dokumentierte KI-Schadensfälle weltweit (Responsible AI Collaborative, OECD-anerkannt, Apache 2.0)</li>
                <li><a href="https://www.edpb.europa.eu/" target="_blank" rel="noopener">EDPB</a> — European Data Protection Board: 83+ verbindliche GDPR-Auslegungs-Guidelines für alle 27 EU-Staaten</li>
                <li><a href="https://www.worldbank.org/en/publication/worldwide-governance-indicators" target="_blank" rel="noopener">WGI</a> — Worldwide Governance Indicators: 6 Dimensionen × 200+ Länder seit 1996 (Voice/Stability/Effectiveness/RoL/Corruption, CC BY 4.0)</li>
                <li><a href="https://www.bis.org/statistics/" target="_blank" rel="noopener">BIS</a> — Bank for International Settlements: Cross-Border-Banking, Property Prices, Policy Rates</li>
                <li><a href="https://www.irena.org/Data" target="_blank" rel="noopener">IRENA</a> — International Renewable Energy Agency: Solar/Wind/Hydro/Bio/Geo-Kapazität für 200+ Länder seit 2000 (CC BY 4.0)</li>
                <li><a href="https://unece.org/transport/transport-statistics" target="_blank" rel="noopener">UNECE Transport</a> — 56 UNECE-Länder: Schienen-/Straßen-/Binnenwasser-/Tram-Statistik (UN Public Domain)</li>
                <li><a href="https://nominatim.openstreetmap.org/" target="_blank" rel="noopener">OpenStreetMap Nominatim</a> — globales Gazetteer für Ortsnamen-Verifikation + Geokoordinaten (ODbL)</li>
                <li><a href="https://developer.mozilla.org/en-US/observatory" target="_blank" rel="noopener">Mozilla HTTP Observatory</a> — Web-Security-Header-Audit (CSP/HSTS/X-Frame etc.) (MPL 2.0)</li>
                <li><a href="https://defillama.com/" target="_blank" rel="noopener">DeFiLlama</a> — DeFi/Crypto-TVL-Aggregator: 350+ Chains, 5.000+ Protokolle (MIT-Lizenz, niche)</li>
                <li><a href="https://data-explorer.oecd.org/" target="_blank" rel="noopener">OECD SDMX Multi-Domain</a> — TALIS (Lehrkräfte) + SOCX (Sozialausgaben) + Family Database + Affordable Housing</li>
                <li><a href="https://data.hub.geosphere.at/dataset/" target="_blank" rel="noopener">GeoSphere SPARTACUS</a> — 1km AT-Klima-Grid (1961-heute), Tag/Monat/Jahr-Aggregate (CC BY 4.0)</li>
                <li><a href="https://www.umweltbundesamt.at/klima/" target="_blank" rel="noopener">UBA Österreich</a> — Treibhausgas-Bilanz nach Sektor (Verkehr/Industrie/Gebäude/Landwirtschaft) (CC BY 4.0)</li>
                <li><a href="https://wits.worldbank.org/" target="_blank" rel="noopener">WITS</a> — World Integrated Trade Solution: Zoll-Tarife + Handelsabkommen (MFN/Applied) für 200+ Länder (Open Data)</li>
                <li><a href="https://ads.atmosphere.copernicus.eu/" target="_blank" rel="noopener">Copernicus CAMS</a> — Atmosphere Monitoring: globale Luftqualität (O3/NO2/PM/CO/Staub) (CC BY 4.0)</li>
                <li><a href="https://www.ecmwf.int/en/forecasts/dataset/ecmwf-reanalysis-v5" target="_blank" rel="noopener">ECMWF ERA5</a> — Klima-Reanalyse 1940-heute, stündliche atmosphärische Variablen (CC BY 4.0)</li>
                <li><a href="https://databrowser.uis.unesco.org/" target="_blank" rel="noopener">UNESCO UIS</a> — 4.000+ Bildungs-Indikatoren, SDG-4-Custodian, 200+ Länder (CC BY-SA 3.0 IGO)</li>
                <li><a href="https://open.fda.gov/" target="_blank" rel="noopener">openFDA</a> — FDA Drug-Labels + FAERS Adverse-Event-Reports + Recalls (Public Domain)</li>
                <li><a href="https://api.iucnredlist.org/" target="_blank" rel="noopener">IUCN Red List</a> — 157.000+ Spezies-Gefährdungsstatus (regional + global Assessments)</li>
                <li><a href="https://www.europeana.eu/" target="_blank" rel="noopener">Europeana</a> — 50+ Mio. digitalisierte EU-Kulturerbe-Objekte aus 4.000+ Institutionen inkl. ÖNB/KHM/Albertina (EUPL v1.2)</li>
                <li><a href="https://www.ncei.noaa.gov/" target="_blank" rel="noopener">NOAA NCEI</a> — Historische Wetter-/Klimadaten weltweit (Stationen, Storm Events, Klima-Normale) (US Public Domain)</li>
                <li><a href="https://www.uspreventiveservicestaskforce.org/" target="_blank" rel="noopener">USPSTF</a> — US Preventive Services Task Force Grade-A/B/C/D-Empfehlungen (Screening, Supplemente) (Public Domain)</li>
                <li><a href="https://api.speciesplus.net/" target="_blank" rel="noopener">CITES Species+</a> — Internationaler Artenhandel-Schutz, 20+ Mio. Handels-Records seit 1975 (UNEP-WCMC)</li>
                <li><a href="https://effectivehealthcare.ahrq.gov/" target="_blank" rel="noopener">AHRQ EPC</a> — US Evidence-based Practice Center Reports (via PubMed-Publisher-Filter) (Public Domain)</li>
                <li><a href="https://whc.unesco.org/" target="_blank" rel="noopener">UNESCO World Heritage</a> — 1.200+ Welterbe-Stätten weltweit inkl. AT (Hallstatt, Schönbrunn, Wien, Wachau)</li>
                <li><a href="https://www.w3.org/TR/WCAG22/" target="_blank" rel="noopener">WCAG 2.2</a> — W3C Web Content Accessibility Guidelines 2.2 (87 Success Criteria, maschinenlesbar) (W3C Document License)</li>
                <li><a href="https://globalcarbonbudget.org/" target="_blank" rel="noopener">Global Carbon Budget</a> — Jährlicher globaler CO2-Budget-Konsens (Global Carbon Project, CC-BY 4.0)</li>
                <li><a href="https://edgar.jrc.ec.europa.eu/" target="_blank" rel="noopener">EDGAR JRC</a> — Emissions Database for Global Atmospheric Research (EU Commission Joint Research Centre, frei für Wiederverwendung)</li>
                <li><a href="https://bti-project.org/" target="_blank" rel="noopener">BTI</a> — Bertelsmann Transformation Index: 137 Transformations-Länder, Demokratie/Marktwirtschaft/Governance (CC-BY 4.0)</li>
                <li><a href="https://worldjusticeproject.org/rule-of-law-index/" target="_blank" rel="noopener">WJP Rule of Law</a> — 143 Länder × 8 Faktoren (Grundrechte, Justiz, Korruption) mit Bürger-Surveys (CC-BY)</li>
                <li><a href="https://www.constituteproject.org/" target="_blank" rel="noopener">Constitute Project</a> — Volltext aller Verfassungen weltweit, REST + RDF (UT Austin, frei)</li>
                <li><a href="https://webaim.org/projects/million/" target="_blank" rel="noopener">WebAIM Million</a> — Jährliches Accessibility-Audit der Top-1M-Websites (WAVE-Engine, Free for Research)</li>
                <li><a href="https://database.espon.eu/" target="_blank" rel="noopener">ESPON</a> — EU territoriale Indikatoren, NUTS-2-Stadt-Land-Vergleiche (frei, ESPON-Programm)</li>
                <li><a href="https://thearda.com/" target="_blank" rel="noopener">ARDA</a> — Association of Religion Data Archives: 1.400+ quantitative Religionsstatistik-Datensätze (Public-Use)</li>
                <li><a href="https://epub.oeaw.ac.at/" target="_blank" rel="noopener">ÖAW EPUB.OEAW</a> — Österreichische Akademie der Wissenschaften Open-Access-Forschungspublikationen seit 2006, OAI-PMH-Standard</li>
                <li><a href="https://ucdp.uu.se/" target="_blank" rel="noopener">UCDP</a> — Uppsala Conflict Data Program (GED v25.1 Geo-Events + UCDP/PRIO Armed Conflict Dataset); akademischer Goldstandard für Battle-Deaths-Statistik (CC-BY 4.0)</li>
                <li><a href="https://www.geonames.org/" target="_blank" rel="noopener">GeoNames</a> — 11+ Mio. geographische Namen weltweit (Wikipedia-Verknüpfung, Postal-Codes, Geokoordinaten); komplementär zu OSM Nominatim (CC-BY 4.0)</li>
                <li><a href="https://dp.la/" target="_blank" rel="noopener">DPLA</a> — Digital Public Library of America: 50+ Mio. Items (Manuskripte, Bilder, Bücher, Audio/Video) aus US-Bibliotheken/Museen/Archiven (DPLA-permissive)</li>
                <li><a href="https://fred.stlouisfed.org/" target="_blank" rel="noopener">FRED</a> — Federal Reserve Bank of St. Louis: 800.000+ US-Wirtschafts-Zeitreihen (CPI, UNRATE, GDP, Fed Funds Rate); kostenlos via API-Key (Public Domain)</li>
                <li><a href="https://www.imf.org/en/Data" target="_blank" rel="noopener">IMF</a> — International Monetary Fund: World Economic Outlook (WEO) + Financial Soundness Indicators; via DBnomics-Mirror als robuster Primary-Pfad nach 2024-URN-Restructure</li>
                <li><a href="https://ilostat.ilo.org/" target="_blank" rel="noopener">ILOSTAT</a> — International Labour Organization Statistics: globale Arbeitsmarkt-Daten (Welt-Arbeitslosenquote, Kinderarbeit, Gender Pay Gap, Working Poor) (CC BY 4.0)</li>
                <li><a href="https://www.eba.europa.eu/risk-and-data-analysis/risk-analysis/risk-dashboard" target="_blank" rel="noopener">EBA Risk Dashboard</a> — European Banking Authority: Quartals-Kennzahlen EU/EEA-Bankensektor (CET1, NPL, Tier-1/2-Ratio, Liquidität) Q4 2024 – Q4 2025</li>
                <li><a href="https://www.internal-displacement.org/" target="_blank" rel="noopener">IDMC</a> — Internal Displacement Monitoring Centre: globale Binnenvertreibung 200+ Länder (Konflikt + Klima), tägliche Updates (CC BY 4.0)</li>
                <li><a href="https://www.cepii.fr/CEPII/en/bdd_modele/" target="_blank" rel="noopener">CEPII BACI</a> — bilateraler Handel auf HS-6-Produktebene, ~200 Länder seit 1995 (via DBnomics-Mirror, Etalab Open Licence 2.0)</li>
                <li><a href="https://www.oenb.at/en/Statistics/" target="_blank" rel="noopener">OeNB SDMX</a> — Österreichische Nationalbank Banken-Statistik (Konsumkredite, Wohnbaudarlehen, Einlagen) via ECB-Direct-SDMX (Mar-2026-Aktualität)</li>
                <li><a href="https://www.parlgov.org/" target="_blank" rel="noopener">ParlGov</a> — Parliaments & Governments Database (EU + OECD 1900-2024): Wahlergebnisse + Regierungs-Koalitionen + Parteien-Positionen</li>
                <li><a href="https://wid.world/" target="_blank" rel="noopener">WID.world</a> — World Inequality Database: Top-1%/10%/Bottom-50%-Vermögens-/Einkommens-Shares, 175+ Länder seit 1980 (Piketty/Saez/Zucman)</li>
                <li><a href="https://www.systemicpeace.org/polityproject.html" target="_blank" rel="noopener">Polity 5</a> — Center for Systemic Peace: 167 Länder Regime-Typologie (-10 bis +10) seit 1800; klassischer Demokratie-Index-Komplement zu V-Dem</li>
                <li><a href="https://www.nber.org/papers" target="_blank" rel="noopener">NBER</a> — National Bureau of Economic Research: Working Papers in Labor / Macro / Finance / Public-Economics, RSS + JSON-API, höchster Akademiker-Standard</li>
                <li><a href="https://cara.georgetown.edu/" target="_blank" rel="noopener">CARA</a> — Center for Applied Research in the Apostolate (Georgetown): Katholische Demografie weltweit (Berufungen, Pfarrei-Daten, Vatikan-Annuarium-Statistik)</li>
            </ul>
            <h3>Faktencheck-Netzwerke</h3>
            <ul>
                <li><a href="https://www.google.com/factcheck/tools" target="_blank" rel="noopener">DataCommons / ClaimReview</a> — Google Fact Check Tools</li>
                <li><a href="https://gadmo.eu/" target="_blank" rel="noopener">GADMO</a> — German-Austrian Digital Media Observatory</li>
                <li><a href="https://euvsdisinfo.eu/" target="_blank" rel="noopener">EUvsDisinfo</a> — EU-Datenbank gegen Desinformation</li>
                <li><a href="https://efcsn.com/" target="_blank" rel="noopener">EFCSN</a> — European Fact-Checking Standards Network</li>
            </ul>
        `,

        // Austria Edition
        austria_edition_link: "🇦🇹 Österreich Edition — alle AT-Quellen ansehen",
        austria_html: `
            <h2>🇦🇹 Österreich Edition</h2>
            <p>Evidora legt einen besonderen Fokus auf österreichische Datenquellen. Für Behauptungen mit Österreich-Bezug werden diese Quellen bevorzugt abgefragt und ausgewiesen.</p>

            <h3>Primäre österreichische Quellen</h3>
            <ul>
                <li><strong><a href="https://data.statistik.gv.at/" target="_blank" rel="noopener">Statistik Austria — Open Government Data</a></strong> (CC BY 4.0) — aktuell 7 Datasets integriert:
                    <ul>
                        <li>Verbraucherpreisindex (VPI, Basis 2020, monatlich, COICOP-Kategorien)</li>
                        <li>Gesundheitsausgaben (SHA-Methodik, 1995–2024)</li>
                        <li>Sterblichkeit nach Kalenderwoche (inkl. Übersterblichkeits-Baseline 2015–2019)</li>
                        <li>Volkswirtschaftliche Gesamtrechnung / BIP (ESA 2010, 1995–2025)</li>
                        <li>Wanderungsstatistik &amp; Einbürgerungen (Bundesland-Detail)</li>
                        <li>Arbeitsmarkt / Arbeitskräfteerhebung (ILO-Arbeitslosenquote, NUTS2 × Alter/Geschlecht)</li>
                        <li>Armut &amp; Ungleichheit (EU-SILC: AROPE, Gini, S80/S20)</li>
                    </ul>
                </li>
                <li><strong><a href="https://www.parlament.gv.at/recherchieren/open-data/" target="_blank" rel="noopener">Parlament.gv.at — Open Data</a></strong> — Nationalrats-Klubstärken und Parlamentsdaten</li>
                <li><strong><a href="https://data.hub.geosphere.at/" target="_blank" rel="noopener">GeoSphere Austria — Data Hub</a></strong> (CC BY 4.0) — Stationsmessungen für die neun Bundesland-Hauptstädte (Wien, Salzburg, Innsbruck, Graz, Linz, Klagenfurt, Bregenz, Eisenstadt, St. Pölten), jährliche Lufttemperatur-Mittelwerte mit WMO-Referenzperiode 1991–2020 und linearem Trend</li>
                <li><strong><a href="https://www.basg.gv.at/marktbeobachtung/amtliche-nachrichten" target="_blank" rel="noopener">BASG — Bundesamt für Sicherheit im Gesundheitswesen</a></strong> — RSS-Feed der amtlichen Nachrichten zu Arzneimittel-Rückrufen, Chargensperren, Sicherheitsinformationen (DHPC) und Medizinprodukt-Warnungen. Trigger nur bei pharmakologischen Claims mit Österreich-Bezug</li>
                <li><strong><a href="https://www.ris.bka.gv.at/" target="_blank" rel="noopener">RIS — Rechtsinformationssystem des Bundes</a></strong> — Live-Suche im Bundesgesetzblatt (BGBl) via offizieller BKA-API. Liefert pro Treffer: Kurztitel, Volltitel, BGBl-Nummer, Ausgabedatum und ELI-URL (zitierfähig). Nennt die Behauptung ein Gesetz und ein Jahr, kommt aus der Änderungsliste dieses Gesetzes dazu, wann der Nationalrat die Änderung beschlossen hat. Trigger nur bei juristischen Claims mit Österreich-Bezug und extrahierbarem Suchterm. Caveat: BGBl-Kundmachungen ≠ konsolidierte aktuelle Fassung</li>
                <li><strong><a href="https://www.bmi.gv.at/411/Alle_Volksbegehren_der_zweiten_Republik.aspx" target="_blank" rel="noopener">BMI — Volksbegehren der zweiten Republik</a></strong> — vollständige Liste aller bundesweiten Volksbegehren seit 1964 (Bundesministerium für Inneres, Abt. III/6 Wahlangelegenheiten). Pro Eintrag: Jahr, Betreff, Eintragungszeitraum, Anzahl gültiger Eintragungen, Stimmbeteiligung in %, Rang und Initiator/Unterstützung. Suche per Wort-Overlap und „Top"-Modus (erfolgreichstes / höchste Beteiligung / neuestes / ältestes Volksbegehren). Trigger nur bei AT-Kontext oder bekanntem Volksbegehren-Namen. Caveat: nur Bundes-Volksbegehren — Landes-Volksbegehren werden hier nicht abgedeckt; Volksbegehren ≠ Volksabstimmung ≠ Volksbefragung</li>
                <li><strong><a href="https://www.bmi.gv.at/412/start.aspx" target="_blank" rel="noopener">BMI — Wahlergebnisse (Bundeswahlbehörde)</a></strong> — Bundesergebnisse aller österreichischen Bundeswahlen seit 1986/1996: 12 Nationalratswahlen (1986–2024), 5 Bundespräsidentenwahlen (1998–2022), 7 Europawahlen (1996–2024). Pro Wahl: vollständige Parteinamen, Kurzkürzel, Stimmen, Prozent-Anteil und Mandate (wo verfügbar). Trigger nur bei explizitem Wahltyp + AT-Kontext, oder bei Partei/Kandidat + Jahr + AT. Caveats: nur Bundesergebnisse (keine Landes-/Wahlkreis-Detail-Aufschlüsselung); BPW 2016 zeigt nur die Wahl-Wiederholung vom 4. Dezember 2016; keine Wahlprognosen, keine politische Bewertung der Parteien</li>
                <li><strong><a href="https://www.parlament.gv.at/recherchieren/open-data/daten-und-lizenz/beschluesse" target="_blank" rel="noopener">Parlament — Abstimmungsverhalten (Open Data)</a></strong> — Klub-spezifisches Abstimmungsverhalten im Nationalrat seit GP XXVI (2017), aktuell ~1.260 Beschlüsse mit Voting-Daten. Pro Beschluss: Datum, Betreff, DOKTYP (RV/A/BUA/BRA), 3.-Lesungs-Ergebnis und welche Klubs dafür/dagegen waren (z.B. ÖVP, SPÖ, FPÖ, GRÜNE, NEOS). Erlaubt Behauptungen wie „FPÖ war einzige Gegenstimme bei X" oder „Wer hat 2023 dem Y zugestimmt?" zu prüfen. Trigger: Voting-Keyword + AT-Kontext. Caveats: nur Nationalrat (kein Bundesrat); seit 2017 (ältere Beschlüsse fehlen); nur DOKTYPs RV/A/BUA/BRA (Petitionen/Volksbegehren-Verhandlungen sind separat). Keine politische Bewertung des Klub-Verhaltens — nur Stimmenverteilung</li>
            </ul>

            <h3>Faktencheck-Partner mit AT-Bezug</h3>
            <ul>
                <li><a href="https://faktencheck.apa.at/" target="_blank" rel="noopener">APA-Faktencheck</a> — Österreichische Presse-Agentur (via GADMO-Feed)</li>
                <li><a href="https://www.mimikama.at/" target="_blank" rel="noopener">Mimikama</a> — österreichischer Verein zur Aufklärung über Internetmissbrauch (via GADMO-Feed)</li>
                <li><a href="https://gadmo.eu/" target="_blank" rel="noopener">GADMO</a> — German-Austrian Digital Media Observatory</li>
            </ul>

            <h3>Internationale Quellen mit AT-Daten</h3>
            <p>Auch folgende internationale Quellen liefern österreichspezifische Daten und werden bei AT-Claims genutzt:</p>
            <ul>
                <li>Eurostat — EU-Statistik inkl. AT-Daten</li>
                <li>WHO Europe (HFA) — Gesundheitsdaten für Österreich</li>
                <li>OECD — Wirtschafts- und Sozialdaten</li>
                <li>EZB — Finanz- und Zinsdaten</li>
                <li>OWID / World Bank — globale Zeitreihen mit AT-Filter</li>
            </ul>

            <p style="margin-top: 20px; font-size: 0.85rem; color: #6b7280;">Die Österreich Edition ist ein inhaltlicher Schwerpunkt, keine separate Version — alle europäischen und wissenschaftlichen Quellen bleiben unverändert verfügbar. Eine vollständige Übersicht aller Quellen findest du unter „<a href="#" onclick="closeModal(event); openModal('sources', event)">Quellen</a>".</p>
        `,

        // Imprint
        imprint_html_configured: `
            <h2>Impressum</h2>
            <h3>Angaben gemäß § 5 ECG</h3>
            <p><strong>{name}</strong></p>
            <p>{location}</p>
            <p>E-Mail: {email}</p>
            <h3>Haftung für Inhalte</h3>
            <p>Die Ergebnisse von Evidora werden automatisch generiert und stellen keine redaktionelle Bewertung dar. Für die Richtigkeit, Vollständigkeit und Aktualität der Ergebnisse wird keine Gewähr übernommen.</p>
            <h3>Haftung für Links</h3>
            <p>Evidora verlinkt auf externe Quellen (PubMed, WHO, EMA etc.). Für deren Inhalte sind ausschließlich die jeweiligen Betreiber verantwortlich.</p>
        `,
        privacy_controller_unconfigured: "der Betreiber dieser Instanz (Angaben im Impressum)",
        imprint_html_unconfigured: `
            <h2>Impressum</h2>
            <p>Der Betreiber dieser Instanz hat noch kein Impressum konfiguriert.</p>
            <p>Wenn du diese Instanz betreibst, setze die folgenden Umgebungsvariablen in deiner <code>.env</code>-Datei:</p>
            <ul>
                <li><code>IMPRESSUM_NAME</code> — Dein Name</li>
                <li><code>IMPRESSUM_EMAIL</code> — Deine E-Mail-Adresse</li>
                <li><code>IMPRESSUM_LOCATION</code> — Dein Standort</li>
            </ul>
        `,

        // Disclaimer
        disclaimer_page_html: `
            <h2>Haftungsausschluss</h2>

            <h3>1. Automatisierter Dienst</h3>
            <p>Evidora ist ein automatisiertes Faktencheck-Tool. Die Ergebnisse werden von einem Sprachmodell (LLM) auf Basis öffentlicher Datenquellen generiert. <strong>Sie stellen keine redaktionelle, wissenschaftliche oder rechtliche Bewertung dar.</strong></p>

            <h3>2. Keine Gewährleistung</h3>
            <p>Für die Richtigkeit, Vollständigkeit und Aktualität der angezeigten Ergebnisse wird keine Gewähr übernommen. Fehlerhafte Bewertungen sind möglich, insbesondere bei:</p>
            <ul>
                <li>Mehrdeutigen oder komplexen Behauptungen</li>
                <li>Themen außerhalb der abgedeckten Datenquellen</li>
                <li>Aktuellen Ereignissen, die noch nicht in den Quellen erfasst sind</li>
            </ul>

            <h3>3. Keine Entscheidungsgrundlage</h3>
            <p>Die Ergebnisse von Evidora sollten <strong>nicht als alleinige Grundlage</strong> für persönliche, medizinische, finanzielle oder politische Entscheidungen verwendet werden. Ziehe im Zweifelsfall professionelle Quellen oder Fachpersonen zu Rate.</p>

            <h3>4. Externe Datenquellen</h3>
            <p>Evidora leitet Suchanfragen an externe APIs weiter (u.a. PubMed, WHO, EMA, Eurostat, EZB, UNHCR, EEA, ECDC, Copernicus, Google Fact Check). Für deren Verfügbarkeit, Richtigkeit und Vollständigkeit übernimmt Evidora keine Verantwortung.</p>
            <p>Je nach Konfiguration erfolgt die KI-Analyse lokal (Ollama) oder über die <strong>Mistral Cloud API</strong> (EU-Server, Paris). Details siehe <a href="#" onclick="openModal('privacy', event)">Datenschutzerklärung</a>.</p>

            <h3>5. Open Source</h3>
            <p>Die Software wird unter der MIT-Lizenz bereitgestellt — <strong>"as is", ohne Garantie jeglicher Art</strong>. Details siehe <a href="https://opensource.org/licenses/MIT" target="_blank" rel="noopener">MIT License</a>.</p>
        `,

        // Privacy
        privacy_html: `
            <h2>Datenschutzerklärung</h2>

            <h3>1. Überblick</h3>
            <p>Der Schutz deiner Daten ist uns wichtig. Diese Seite erklärt, welche Daten verarbeitet werden — und welche nicht.</p>
            <p>Verantwortlich für die Verarbeitung: {verantwortlich}</p>
            <p>Unser Server steht bei der Hetzner Online GmbH (Industriestraße 25, 91710 Gunzenhausen, Deutschland) in einem Rechenzentrum in Nürnberg.</p>

            <h3>2. Was wir NICHT tun</h3>
            <ul>
                <li>Keine Cookies (weder Tracking- noch Werbe-Cookies)</li>
                <li>Keine Nutzerkonten oder Registrierung</li>
                <li>Keine Analyse-Tools (kein Google Analytics o.Ä.)</li>
                <li>Keine Weitergabe von Daten an Dritte zu Werbezwecken</li>
                <li>Keine dauerhafte Speicherung deiner Eingaben auf unseren Servern</li>
                <li>Keine IP-Adressen in unseren Zugriffs- und Anwendungsprotokollen</li>
            </ul>

            <h3>3. Welche Daten verarbeitet werden</h3>

            <h4>a) Deine Behauptung</h4>
            <p>Deine Behauptung wird an unseren Server gesendet und dort geprüft. Für die KI-Analyse übermittelt unser Server sie an die API von <strong>Mistral AI</strong> (Paris, Frankreich). Mistral verarbeitet diese Daten in der EU und bewahrt Ein- und Ausgaben der API nach eigenen Angaben 30 Tage zur Missbrauchserkennung auf (<a href="https://legal.mistral.ai/terms/privacy-policy/" target="_blank" rel="noopener">Datenschutzrichtlinie von Mistral</a>). In unseren Kontoeinstellungen bei Mistral ist die Nutzung unserer API-Aufrufe zum Training der Modelle ausgeschaltet; sogenannte Labs-Modelle, für die das nicht gilt, sind nicht aktiviert.</p>
            <p>Auf unserem Server wird deine Behauptung <strong>nicht dauerhaft gespeichert</strong>: Damit eine gleiche Frage nicht doppelt geprüft wird, bleiben Behauptung, daraus gebildete Suchbegriffe und Ergebnis nach der Prüfung bis zu 30 Minuten im Arbeitsspeicher und werden danach verworfen, auch bei einem Neustart des Dienstes.</p>

            <h4>b) Externe Quellenabfragen</h4>
            <p>Um Fakten zu prüfen, schickt unser Server <strong>Suchbegriffe</strong>, die aus deiner Behauptung gebildet werden, an öffentliche Dienste, die Evidora live abfragt — unter anderem an:</p>
            <ul>
                <li>Google Fact Check Tools (Google, USA) — bestehende Faktenchecks</li>
                <li>PubMed, MedlinePlus und ClinicalTrials.gov (U.S. National Library of Medicine, USA) — medizinische Studien und Informationen</li>
                <li>Europe PMC (EMBL-EBI, Vereinigtes Königreich) — biomedizinische Literatur</li>
                <li>Semantic Scholar (Allen Institute for AI, USA), OpenAlex (OurResearch, USA) und Crossref — wissenschaftliche Literatur</li>
                <li>Wikipedia und Wikidata (Wikimedia Foundation, USA) — Nachschlagewerke</li>
                <li>Europeana (EU) — Kulturerbe</li>
                <li>CDC Open Data (USA) und WHO — Gesundheitsdaten</li>
                <li>Mimikama (Österreich) — Faktenchecks</li>
                <li>GeoNames und OpenStreetMap Nominatim — nur für Ortsnamen</li>
            </ul>
            <p>Die Anfragen stellt unser Server, nicht dein Browser: Deine IP-Adresse wird dabei nicht übermittelt. Nennt deine Behauptung eine Person, kann ihr Name als Suchbegriff an diese Dienste gehen. Viele weitere Quellen liegen als Datensätze auf unserem Server und erhalten keine Anfrage. Die Dienste unterliegen ihren eigenen Datenschutzrichtlinien.</p>

            <h4>c) Im Browser gespeicherte Daten</h4>
            <p>Im <strong>localStorage</strong> deines Browsers speichern wir deine gewählte Sprache (DE/EN) und deine letzten 10 Prüfungen (Behauptung, Ergebnis, Datum), damit du sie unter „Letzte Checks“ wieder aufrufen kannst. Beides bleibt auf deinem Gerät und wird nicht an den Server gesendet. Den Verlauf löschst du mit „Verlauf löschen“. Das sind keine Cookies.</p>

            <h4>d) Server-Logs</h4>
            <p>Unser Server führt diese Protokolle:</p>
            <ul>
                <li><strong>Zugriffsprotokoll des Webservers:</strong> Zeitpunkt, Anfragemethode, aufgerufener Pfad ohne Parameter, Protokoll, Statuscode, Größe und Dauer der Antwort. Keine IP-Adresse, keine Browserkennung, keine Herkunftsseite. Gelöscht nach spätestens 31 Tagen.</li>
                <li><strong>Protokoll des Prüfdienstes:</strong> Fehlermeldungen, Kategorie der Anfrage, abgefragte Quellen und die Zahl ihrer Treffer, Ergebnis und Konfidenz sowie der Verbrauch der KI-Aufrufe. Wörter deiner Behauptung und der daraus gebildeten Suchbegriffe werden vor dem Schreiben unkenntlich gemacht; stehen bleiben Zahlen, Wörter mit weniger als vier Buchstaben, häufige Füllwörter und Begriffe, die eine Quelle selbst aus deiner Behauptung ableitet (etwa ein Synonym). Gelöscht nach spätestens 31 Tagen.</li>
                <li><strong>Fehlerprotokoll des Webservers:</strong> Bei technischen Fehlern enthält es deine IP-Adresse, die aufgerufene Adresse und eine Fehlerbeschreibung. Gelöscht nach spätestens 8 Tagen.</li>
            </ul>
            <p>Zusätzlich bewahrt die Container-Software die Ausgaben von Webserver und Prüfdienst auf (ohne IP-Adressen, mit unkenntlich gemachten Behauptungen), bis der jeweilige Dienst aktualisiert wird, höchstens 100 MB je Dienst. Für die Qualitätssicherung zählen wir außerdem, wie oft bestimmte interne Prüfregeln greifen (Datum, Ergebnis, Thema des Fakts) — ohne Behauptung und ohne IP-Adresse.</p>
            <p>Um höchstens 10 Prüfungen pro Minute zuzulassen, merkt sich der Prüfdienst im Arbeitsspeicher einen Kennwert, der aus deiner IP-Adresse gebildet wird, nicht die IP-Adresse selbst. Der Schlüssel dafür liegt nur im Arbeitsspeicher und entsteht bei jedem Neustart neu. Der Kennwert wird spätestens 90 Sekunden nach deiner letzten Prüfung gelöscht; in Dateien oder Protokolle schreibt der Prüfdienst ihn nicht.</p>

            <h4>e) Geteilte Links und Meldungen</h4>
            <p>Ein geteilter Link trägt die Behauptung hinter dem #-Zeichen. Diesen Teil überträgt der Browser nicht an unseren Server. Wenn du ein Ergebnis mit „Ergebnis melden“ meldest, öffnet sich dein E-Mail-Programm mit Behauptung und Ergebnis; schickst du die E-Mail ab, erhalten wir deine E-Mail-Adresse und den Inhalt. Wir verwenden beides nur, um die Meldung zu bearbeiten, bewahren die E-Mail auf, bis die Meldung bearbeitet ist, und löschen sie danach.</p>

            <h3>4. Rechtsgrundlage</h3>
            <p>Die Verarbeitung erfolgt auf Basis von Art. 6 Abs. 1 lit. f DSGVO (berechtigtes Interesse: Bereitstellung und Absicherung des Dienstes). Personenbezogene Daten speichern wir nur im Fehlerprotokoll des Webservers (IP-Adresse, höchstens 8 Tage) und, wenn du uns schreibst, deine E-Mail. Für diese Daten stehen dir die Rechte nach Art. 15 bis 21 DSGVO zu, insbesondere auf Auskunft, Löschung und Widerspruch, sowie das Recht auf Beschwerde bei der Datenschutzbehörde.</p>

            <h3>5. Datenquellen & Lizenzen</h3>
            <p>Evidora nutzt ausschließlich öffentlich zugängliche Datenquellen. Hier die wichtigsten mit ihren Nutzungsbedingungen; weitere stehen unter „Quellen“:</p>
            <ul>
                <li><strong>PubMed / NCBI</strong> — öffentliche Datenbank der U.S. National Library of Medicine. Nutzung gemäß <a href="https://www.ncbi.nlm.nih.gov/home/about/policies/" target="_blank" rel="noopener">NCBI Policies</a></li>
                <li><strong>WHO GHO</strong> — offene Gesundheitsdaten der Weltgesundheitsorganisation. <a href="https://www.who.int/about/policies/publishing/copyright" target="_blank" rel="noopener">WHO Copyright Policy</a></li>
                <li><strong>EMA</strong> — offene Medikamentendaten der Europäischen Arzneimittel-Agentur; Weiterverwendung mit Quellenangabe erlaubt. <a href="https://www.ema.europa.eu/en/about-us/legal-notice" target="_blank" rel="noopener">EMA Legal Notice</a></li>
                <li><strong>EFSA</strong> — wissenschaftliche Gutachten der Europäischen Behörde für Lebensmittelsicherheit via CrossRef/EFSA Journal. <a href="https://www.efsa.europa.eu/en/about/legal" target="_blank" rel="noopener">EFSA Legal Notice</a></li>
                <li><strong>Copernicus CDS</strong> — Klimadaten des ECMWF/EU. <a href="https://cds.climate.copernicus.eu/datasets" target="_blank" rel="noopener">Copernicus Licence</a></li>
                <li><strong>Eurostat</strong> — offene EU-Statistiken; Weiterverwendung mit Quellenangabe erlaubt. <a href="https://ec.europa.eu/eurostat/web/main/help/copyright-notice" target="_blank" rel="noopener">Eurostat Copyright</a></li>
                <li><strong>EZB</strong> — Leitzinsen, Wechselkurse und Geldmengen der Europäischen Zentralbank. <a href="https://data.ecb.europa.eu/help/api/overview" target="_blank" rel="noopener">ECB Data Portal</a></li>
                <li><strong>UNHCR</strong> — Flüchtlings- und Asylstatistiken des UN-Flüchtlingshilfswerks. <a href="https://www.unhcr.org/refugee-statistics/" target="_blank" rel="noopener">UNHCR Refugee Data</a></li>
                <li><strong>EEA</strong> — Umweltdaten der Europäischen Umweltagentur. <a href="https://www.eea.europa.eu/en/legal-notice" target="_blank" rel="noopener">EEA Legal Notice</a></li>
                <li><strong>ECDC</strong> — Surveillance-Daten des European Centre for Disease Prevention and Control. <a href="https://www.ecdc.europa.eu/en/copyright" target="_blank" rel="noopener">ECDC Copyright</a></li>
                <li><strong>Statistik Austria</strong> — amtliche österreichische Statistiken (CC BY 4.0). <a href="https://data.statistik.gv.at/" target="_blank" rel="noopener">Statistik Austria OGD</a></li>
                <li><strong>GeoSphere Austria</strong> — Klima-Stationsdaten der Bundesanstalt für Meteorologie (CC BY 4.0). <a href="https://data.hub.geosphere.at/" target="_blank" rel="noopener">GeoSphere Data Hub</a></li>
                <li><strong>BASG</strong> — amtliche Mitteilungen des Bundesamts für Sicherheit im Gesundheitswesen (gemeinfrei, § 7 UrhG-AT). <a href="https://www.basg.gv.at/marktbeobachtung/amtliche-nachrichten" target="_blank" rel="noopener">BASG Amtliche Nachrichten</a></li>
                <li><strong>RIS</strong> — Rechtsinformationssystem des Bundes (BKA) über die Open-Data-Schnittstelle (CC BY 4.0). <a href="https://www.ris.bka.gv.at/UI/Ogd.aspx" target="_blank" rel="noopener">RIS Open Data</a></li>
                <li><strong>BMI Volksbegehren</strong> — amtliche Liste aller bundesweiten Volksbegehren der zweiten Republik (BMI, Abt. III/6 Wahlangelegenheiten; gemeinfrei, § 7 UrhG-AT). <a href="https://www.bmi.gv.at/411/Alle_Volksbegehren_der_zweiten_Republik.aspx" target="_blank" rel="noopener">BMI Volksbegehren</a></li>
                <li><strong>BMI Wahlen / Bundeswahlbehörde</strong> — amtliche Bundesergebnisse aller österreichischen Bundeswahlen (Nationalrats-, Bundespräsidenten-, Europawahlen; gemeinfrei, § 7 UrhG-AT). <a href="https://www.bmi.gv.at/412/start.aspx" target="_blank" rel="noopener">BMI Wahlen</a></li>
                <li><strong>Parlament Abstimmungen</strong> — Klub-Abstimmungsverhalten zu Nationalrats-Beschlüssen aus dem Open-Data-Portal des Parlaments (CC BY 4.0). <a href="https://www.parlament.gv.at/recherchieren/open-data/" target="_blank" rel="noopener">Parlament Open Data</a></li>
                <li><strong>AT Factbook</strong> — kuratierte österreichische Faktoide aus offiziellen Primärquellen (Bildungsdirektion Wien zu Religionsbekenntnissen an Wiener Pflichtschulen; BMF-Förderungsbericht zu Bundesförderungen; Statistik Austria zur ESVG-2010-Förderquote; Sozialministerium zu Mindestsicherung und Pensionsanpassung; E-Control zu Energie-Tarifen; AT-spezifische Counter-Topics zu Falschmeldungen wie 22-Mio-Behandlungen, Eingebürgerten-Sozialleistungen und Mobilfunk-Krebs). Manuell aktualisiert; ergänzt API-lose AT-Statistiken.</li>
                <li><strong>BKA PKS</strong> — Polizeiliche Kriminalstatistik + Lagebericht Suchtmittel (statisch curated aus den jährlichen BKA-PDF-Berichten; Hauptbericht 2024 mit Tatverdächtigen-Anteilen, Wien-Bezirks-Statistik, Aufklärungsquote, Suchtmittel-Trends).</li>
                <li><strong>DACH Factbook</strong> — kuratierte deutsche und schweizerische Faktoide für Boulevardpresse-Falschmeldungen (BAMF-Asylstatistik, deutsches Bürgergeld + ifo/DGB-Counter, GEG-Heizungsgesetz + RWI-Counter, Schweizer AHV-Reform + Ergänzungsleistungen, IPCC-/WHO-Counter zu Klima- und Krebs-Misinformation, CORRECTIV-Counter zu AfD-Behauptungen).</li>
                <li><strong>Cochrane Reviews</strong> — Systematische Reviews via PubMed (höchste Evidenzstufe)</li>
                <li><strong>GADMO Faktenchecks</strong> — Deutschsprachige Faktenchecks (APA). <a href="https://gadmo.eu" target="_blank" rel="noopener">GADMO</a></li>
                <li><strong>EFCSN-Faktenchecker</strong> — über die <a href="https://developers.google.com/fact-check/tools/api" target="_blank" rel="noopener">Google Fact Check Tools API</a> (ClaimReview-Daten von Correctiv, AFP, dpa u.a.)</li>
            </ul>
            <p>Suchicon: <a href="https://github.com/google/material-design-icons" target="_blank" rel="noopener">Google Material Design Icons</a> (Apache 2.0 Lizenz).</p>
        `,
    },

    en: {
        // Meta
        page_title: "Evidora.eu — Fact Check",
        tagline: "European fact-checking against fake news",

        // Search
        placeholder: 'Enter a claim, e.g. "Vaccines cause autism"',
        search_btn: "Fact Check",
        hint_health: "Health",
        hint_climate: "Climate",
        hint_economy: "Economy",
        hint_education: "Education",
        hint_migration: "Migration",
        hint_gender: "Gender Equality",
        // Clickable example claims for the home page.
        // Pool of 16 — ``app.js`` picks 8 at random per page-load, so each
        // visit shows a different mix. Coverage: science (4), climate/
        // energy (3), education (2), esoteric (3), AT tabloid (3),
        // justice (1) — all verified across the 10 stress-tests.
        examples_label: "Or try it directly:",
        example_claims: [
            { icon: "💉", text: "Vaccines cause autism." },
            { icon: "🌡️", text: "2024 was the warmest year on record globally." },
            { icon: "🚆", text: "Austrian Federal Railways are more punctual than Germany's Deutsche Bahn." },
            { icon: "🏫", text: "Austria suffers from a nationwide teacher shortage." },
            { icon: "🏠", text: "Housing in Austria has become unaffordable since 2010." },
            { icon: "⚖️", text: "Schrems II makes all US cloud services illegal in Europe." },
            { icon: "📰", text: "Krone receives the most government advertising in Austria." },
            { icon: "📡", text: "Cancer is mainly caused by mobile phone radiation." },
            { icon: "✨", text: "Healing crystals like rose quartz have healing energies." },
            { icon: "🌙", text: "The full moon noticeably affects people's sleep." },
            { icon: "🔮", text: "Astrology can predict a person's character." },
            { icon: "⚛️", text: "Nuclear power has the lowest deaths per terawatt-hour of any electricity source." },
            { icon: "🌳", text: "Austria's CO₂ emissions have significantly decreased since 2010." },
            { icon: "🚭", text: "E-cigarettes are completely harmless for teenagers." },
            { icon: "📚", text: "Holding students back a year demonstrably helps them learn." },
            { icon: "🤖", text: "ChatGPT makes students dumb and ruins their writing skills." },
        ],
        beta_notice: "This project is under active development.",
        beta_notice_online: "This project is under active development. AI analysis on this online version is processed via the Mistral Cloud API (EU servers, Paris).",

        // Loading
        loading_analyze: "Analyzing claim...",
        loading_search: "Searching sources...",
        loading_synthesize: "Creating verdict...",
        step_analyze: "Claim analysis",
        step_search: "Search sources",
        step_synthesize: "Generate result",

        // Verdicts
        verdict_true: "True",
        verdict_mostly_true: "Mostly true",
        verdict_mixed: "Mixed",
        verdict_mostly_false: "Mostly false",
        verdict_false: "False",
        verdict_unverifiable: "Unverifiable",

        // Source coverage
        source_coverage: "Source coverage:",
        source_coverage_detail: "{with} of {total} sources returned results",
        source_coverage_low: "Low source coverage — verdict is based on few sources. Interpret with caution.",
        source_coverage_single: "Only a single source returned results. The verdict is therefore not very robust.",
        source_coverage_none: "No source returned results. The claim could not be verified.",
        source_pack_tooltip: "Curated consensus pack — methodologically vetted top sources (agencies, Cochrane reviews, peer-reviewed studies)",
        source_live_tooltip: "Live-API hit — fresh online search in this source",
        source_miss_tooltip: "Source was queried but returned no relevant results",
        source_pack_label: "Curated",
        confidence_pack_boost: "{packs} curated consensus source(s) found — elevated methodological certainty.",

        // Evidence
        confidence: "Confidence:",
        confidence_tooltip: "Confidence indicates how certain the AI model is about its assessment — based on objective source strength. Very high (≥95%): 5+ peer-reviewed top sources concurring. High (85-94%): 3-5 strong sources. Medium (70-84%): 1-2 strong sources or methodological disagreement (e.g. IARC vs EFSA on glyphosate). Limited (50-69%): contradictory findings, verdict often 'mixed'. Low (<50%): little evidence, verdict often 'unverifiable'. Confidence is additionally capped based on source count and evidence strength to counter LLM overconfidence.",
        evidence_title: "Evidence",
        strength_strong: "Strong",
        strength_moderate: "Moderate",
        strength_weak: "Weak",
        sources_title: "Sources in Detail",
        source_fallback: "Source",
        link_tot: "Link no longer available",

        // Error
        error_title: "Error",
        error_retry: "Try again",
        error_server: "Server error",
        error_claim_too_short: "Claim too short — please enter at least 2 words.",
        error_claim_too_long: "Claim too long — maximum 500 characters allowed.",
        chars_remaining: "characters remaining",
        tips_btn: "Tips",
        tips_motto: "\u201cWhereof one can speak, thereof one must speak clearly.\u201d — Wittgenstein",
        tips_1: "<strong>Be specific:</strong> \u201cVaccines are dangerous\u201d → \u201cmRNA vaccines increase heart attack risk\u201d",
        tips_2: "<strong>Include numbers & timeframe:</strong> \u201cInflation is high\u201d → \u201cEU inflation exceeded 5% in 2024\u201d",
        tips_3: "<strong>One claim per check:</strong> Don\u2019t combine multiple statements in one sentence.",
        tips_4: "<strong>Drop the source:</strong> \u201cAccording to Twitter ...\u201d → just enter the claim itself.",
        claim_display_label: "Claim checked",
        error_rate_limit: "Too many requests. Please wait a moment.",
        error_empty: "Claim must not be empty.",
        error_credits_exhausted: "The AI service is temporarily unavailable (API credits exhausted). Please try again later.",

        // Disclaimer
        disclaimer_default: "This is an automated check and does not replace professional fact-checking.",

        // Actions
        btn_export_pdf: "Save as PDF",
        btn_share: "Copy link",
        share_copied: "Link copied!",
        // Toast messages
        toast_pdf: "Preparing PDF …",
        toast_link_copied: "Link copied to clipboard.",
        toast_link_failed: "Could not copy link.",
        toast_mail_opened: "Opening your email client.",
        btn_report: "Report result",
        report_subject: "Incorrect result",
        report_claim: "Claim",
        report_verdict: "Verdict",
        report_summary: "Summary",
        report_reason: "What is wrong with the result? (please describe)",
        dev_notice: "This project is under active development. The AI analysis of this online version uses the Mistral Cloud API (EU servers, Paris).",

        // Search history
        history_title: "Recent checks",
        history_clear: "Clear history",

        // Footer
        footer_main: "Evidora.eu — European Fact Check",
        footer_note: "Automated check — does not replace professional fact-checking",
        footer_opensource: "Open Source on GitHub",
        privacy_link: "Privacy Policy",
        imprint_link: "Legal Notice",
        sources_link: "Sources",
        disclaimer_link: "Disclaimer",
        sources_html: `
            <h2>Sources</h2>
            <p>Evidora checks claims against the following scientific databases and official sources:</p>
            <h3>Scientific Databases</h3>
            <ul>
                <li><a href="https://pubmed.ncbi.nlm.nih.gov/" target="_blank" rel="noopener">PubMed</a> — Biomedical literature (NIH/NLM)</li>
                <li><a href="https://www.cochranelibrary.com/" target="_blank" rel="noopener">Cochrane Library</a> — Systematic reviews & meta-analyses</li>
                <li><a href="https://europepmc.org/" target="_blank" rel="noopener">Europe PMC</a> — European biomedical literature</li>
                <li><a href="https://www.semanticscholar.org/" target="_blank" rel="noopener">Semantic Scholar</a> — AI-powered literature database (Allen Institute)</li>
                <li><a href="https://openalex.org/" target="_blank" rel="noopener">OpenAlex</a> — Open catalog of scholarly works</li>
                <li><a href="https://clinicaltrials.gov/" target="_blank" rel="noopener">ClinicalTrials.gov</a> — Clinical trials registry (NIH)</li>
            </ul>
            <h3>Official Institutions</h3>
            <ul>
                <li><a href="https://www.who.int/data/gho" target="_blank" rel="noopener">WHO</a> — World Health Organization</li>
                <li><a href="https://gateway.euro.who.int/en/hfa-explorer/" target="_blank" rel="noopener">WHO Europe (HFA)</a> — Health for All Explorer</li>
                <li><a href="https://www.ema.europa.eu/" target="_blank" rel="noopener">EMA</a> — European Medicines Agency</li>
                <li><a href="https://www.efsa.europa.eu/" target="_blank" rel="noopener">EFSA</a> — European Food Safety Authority</li>
                <li><a href="https://www.ecdc.europa.eu/" target="_blank" rel="noopener">ECDC</a> — European Centre for Disease Prevention and Control</li>
                <li><a href="https://ec.europa.eu/eurostat" target="_blank" rel="noopener">Eurostat</a> — Statistical Office of the EU</li>
                <li><a href="https://www.ecb.europa.eu/" target="_blank" rel="noopener">ECB</a> — European Central Bank</li>
                <li><a href="https://www.eea.europa.eu/" target="_blank" rel="noopener">EEA</a> — European Environment Agency</li>
                <li><a href="https://www.copernicus.eu/" target="_blank" rel="noopener">Copernicus</a> — EU Earth Observation Programme</li>
                <li><a href="https://www.oecd.org/" target="_blank" rel="noopener">OECD</a> — Organisation for Economic Co-operation and Development</li>
                <li><a href="https://www.unhcr.org/" target="_blank" rel="noopener">UNHCR</a> — UN Refugee Agency</li>
                <li><a href="https://data.worldbank.org/" target="_blank" rel="noopener">World Bank</a> — World Bank Open Data</li>
                <li><a href="https://ourworldindata.org/" target="_blank" rel="noopener">OWID</a> — Our World in Data</li>
                <li><a href="https://data.statistik.gv.at/" target="_blank" rel="noopener">Statistik Austria</a> — Austrian official statistics (OGD)</li>
                <li><a href="https://data.hub.geosphere.at/" target="_blank" rel="noopener">GeoSphere Austria</a> — Climate station data (klima-v2-1y)</li>
                <li><a href="https://www.basg.gv.at/" target="_blank" rel="noopener">BASG</a> — Austrian Federal Office for Safety in Health Care (medicines safety alerts)</li>
                <li><a href="https://www.ris.bka.gv.at/" target="_blank" rel="noopener">RIS</a> — Federal Legal Information System (Bundesgesetzblatt / Federal Law Gazette)</li>
                <li><a href="https://www.bmi.gv.at/411/start.aspx" target="_blank" rel="noopener">BMI Popular Initiatives</a> — official list of all Austrian federal popular initiatives (Volksbegehren) since 1964</li>
                <li><a href="https://www.bmi.gv.at/412/start.aspx" target="_blank" rel="noopener">BMI Elections</a> — federal results of all Austrian National Council, Federal Presidential and European Parliament elections</li>
                <li><a href="https://www.parlament.gv.at/recherchieren/open-data/" target="_blank" rel="noopener">Parliamentary Voting Records</a> — club voting behaviour for National Council decisions since 2017</li>
                <li><strong>AT Factbook</strong> — curated Austrian fact records from official primary sources (Vienna school authority, Federal Ministry of Finance subsidy report, Statistik Austria, social ministry, E-Control)</li>
                <li><a href="https://www.bundeskriminalamt.at/" target="_blank" rel="noopener">BKA PKS</a> — Austrian Police Crime Statistics + Drug Crime Report</li>
                <li><strong>DACH Factbook</strong> — curated German + Swiss fact records for tabloid misinformation (BAMF asylum, Bürgergeld, heating law, AHV pension, CORRECTIV/IPCC counters)</li>
                <li><a href="https://v-dem.net/" target="_blank" rel="noopener">V-Dem</a> — Varieties of Democracy (University of Gothenburg)</li>
                <li><a href="https://www.transparency.org/en/cpi" target="_blank" rel="noopener">Transparency International</a> — Corruption Perceptions Index</li>
                <li><a href="https://rsf.org/en/index" target="_blank" rel="noopener">Reporters Without Borders (RSF)</a> — World Press Freedom Index</li>
                <li><a href="https://www.sipri.org/databases/milex" target="_blank" rel="noopener">SIPRI</a> — Military Expenditure Database</li>
                <li><a href="https://www.idea.int/data-tools/data/voter-turnout-database" target="_blank" rel="noopener">International IDEA</a> — Voter Turnout Database</li>
                <li><a href="https://www.parlament.gv.at/recherchieren/open-data/" target="_blank" rel="noopener">Parlament.gv.at</a> — Austrian Parliament Open Data (Nationalrat seat shares)</li>
            </ul>
            <h3>Extended Live-API Sources (2026)</h3>
            <p style="font-size: 0.9rem; color: #6b7280;">In 2026, additional live-API sources were integrated (from the Metastudien-Quellen-Inventar): <strong>54 verified production-ready live-API connectors</strong> (the complete list follows) with a 97% Hard-PASS rate in the 101-Claim Comprehensive Test (2026-05-20).</p>
            <ul>
                <li><a href="https://db.nomics.world/" target="_blank" rel="noopener">DBnomics</a> — Meta-aggregator for 50,000+ economic time-series from ECB, IMF, OECD, BIS, World Bank, FRED, OeNB, CEPII, INSEE etc. (AGPL/ODbL)</li>
                <li><a href="https://nvd.nist.gov/" target="_blank" rel="noopener">NIST NVD</a> — US National Vulnerability Database: 351k+ CVEs with CVSS scores + CISA KEV status (Public Domain)</li>
                <li><a href="https://eric.ed.gov/" target="_blank" rel="noopener">ERIC</a> — Education Resources Information Center: 1.6M peer-reviewed education research records since 1966 (US IES, Public Domain)</li>
                <li><a href="https://www.doabooks.org/" target="_blank" rel="noopener">DOAB</a> — Directory of Open Access Books: 70,000+ peer-reviewed OA books from 600+ publishers, focus on humanities/social sciences</li>
                <li><a href="https://attack.mitre.org/" target="_blank" rel="noopener">MITRE ATT&CK</a> — global standard for adversary tactics/techniques/procedures (TTPs) + APT group attribution (royalty-free)</li>
                <li><a href="https://incidentdatabase.ai/" target="_blank" rel="noopener">AI Incident Database</a> — 3,500+ documented AI harm cases worldwide (Responsible AI Collaborative, OECD-recognized, Apache 2.0)</li>
                <li><a href="https://www.edpb.europa.eu/" target="_blank" rel="noopener">EDPB</a> — European Data Protection Board: 83+ binding GDPR interpretation guidelines for all 27 EU member states</li>
                <li><a href="https://www.worldbank.org/en/publication/worldwide-governance-indicators" target="_blank" rel="noopener">WGI</a> — Worldwide Governance Indicators: 6 dimensions × 200+ countries since 1996 (CC BY 4.0)</li>
                <li><a href="https://www.bis.org/statistics/" target="_blank" rel="noopener">BIS</a> — Bank for International Settlements: cross-border banking, property prices, policy rates</li>
                <li><a href="https://www.irena.org/Data" target="_blank" rel="noopener">IRENA</a> — International Renewable Energy Agency: solar/wind/hydro/bio/geo capacity for 200+ countries since 2000 (CC BY 4.0)</li>
                <li><a href="https://unece.org/transport/transport-statistics" target="_blank" rel="noopener">UNECE Transport</a> — 56 UNECE countries: rail/road/inland-water/tram statistics (UN Public Domain)</li>
                <li><a href="https://nominatim.openstreetmap.org/" target="_blank" rel="noopener">OpenStreetMap Nominatim</a> — global gazetteer for place-name verification + geocoordinates (ODbL)</li>
                <li><a href="https://developer.mozilla.org/en-US/observatory" target="_blank" rel="noopener">Mozilla HTTP Observatory</a> — web security header audit (CSP/HSTS/X-Frame etc.) (MPL 2.0)</li>
                <li><a href="https://defillama.com/" target="_blank" rel="noopener">DeFiLlama</a> — DeFi/crypto TVL aggregator: 350+ chains, 5,000+ protocols (MIT licence, niche)</li>
                <li><a href="https://data-explorer.oecd.org/" target="_blank" rel="noopener">OECD SDMX Multi-Domain</a> — TALIS (teachers) + SOCX (social expenditure) + Family Database + Affordable Housing</li>
                <li><a href="https://data.hub.geosphere.at/dataset/" target="_blank" rel="noopener">GeoSphere SPARTACUS</a> — 1km Austrian climate grid (1961-present), daily/monthly/yearly aggregates (CC BY 4.0)</li>
                <li><a href="https://www.umweltbundesamt.at/klima/" target="_blank" rel="noopener">UBA Austria</a> — Austrian GHG inventory by sector (transport/industry/buildings/agriculture) (CC BY 4.0)</li>
                <li><a href="https://wits.worldbank.org/" target="_blank" rel="noopener">WITS</a> — World Integrated Trade Solution: tariffs + trade agreements (MFN/Applied) for 200+ countries (Open Data)</li>
                <li><a href="https://ads.atmosphere.copernicus.eu/" target="_blank" rel="noopener">Copernicus CAMS</a> — Atmosphere Monitoring: global air quality (O3/NO2/PM/CO/dust) (CC BY 4.0)</li>
                <li><a href="https://www.ecmwf.int/en/forecasts/dataset/ecmwf-reanalysis-v5" target="_blank" rel="noopener">ECMWF ERA5</a> — Climate reanalysis 1940-present, hourly atmospheric variables (CC BY 4.0)</li>
                <li><a href="https://databrowser.uis.unesco.org/" target="_blank" rel="noopener">UNESCO UIS</a> — 4,000+ education indicators, SDG-4 custodian, 200+ countries (CC BY-SA 3.0 IGO)</li>
                <li><a href="https://open.fda.gov/" target="_blank" rel="noopener">openFDA</a> — FDA Drug Labels + FAERS Adverse Event Reports + Recalls (Public Domain)</li>
                <li><a href="https://api.iucnredlist.org/" target="_blank" rel="noopener">IUCN Red List</a> — 157,000+ species conservation status (regional + global assessments)</li>
                <li><a href="https://www.europeana.eu/" target="_blank" rel="noopener">Europeana</a> — 50+ million digitised EU cultural heritage objects from 4,000+ institutions incl. ÖNB/KHM/Albertina (EUPL v1.2)</li>
                <li><a href="https://www.ncei.noaa.gov/" target="_blank" rel="noopener">NOAA NCEI</a> — Historical weather/climate data worldwide (stations, storm events, climate normals) (US Public Domain)</li>
                <li><a href="https://www.uspreventiveservicestaskforce.org/" target="_blank" rel="noopener">USPSTF</a> — US Preventive Services Task Force Grade A/B/C/D recommendations (screening, supplements) (Public Domain)</li>
                <li><a href="https://api.speciesplus.net/" target="_blank" rel="noopener">CITES Species+</a> — International wildlife trade regulation, 20+ million trade records since 1975 (UNEP-WCMC)</li>
                <li><a href="https://effectivehealthcare.ahrq.gov/" target="_blank" rel="noopener">AHRQ EPC</a> — US Evidence-based Practice Center Reports (via PubMed publisher filter) (Public Domain)</li>
                <li><a href="https://whc.unesco.org/" target="_blank" rel="noopener">UNESCO World Heritage</a> — 1,200+ world heritage sites worldwide including AT (Hallstatt, Schönbrunn, Vienna, Wachau)</li>
                <li><a href="https://www.w3.org/TR/WCAG22/" target="_blank" rel="noopener">WCAG 2.2</a> — W3C Web Content Accessibility Guidelines 2.2 (87 Success Criteria, machine-readable) (W3C Document License)</li>
                <li><a href="https://globalcarbonbudget.org/" target="_blank" rel="noopener">Global Carbon Budget</a> — Annual global CO2 budget consensus (Global Carbon Project, CC-BY 4.0)</li>
                <li><a href="https://edgar.jrc.ec.europa.eu/" target="_blank" rel="noopener">EDGAR JRC</a> — Emissions Database for Global Atmospheric Research (EU Commission Joint Research Centre, free reuse)</li>
                <li><a href="https://bti-project.org/" target="_blank" rel="noopener">BTI</a> — Bertelsmann Transformation Index: 137 transformation countries, Democracy/Market Economy/Governance (CC-BY 4.0)</li>
                <li><a href="https://worldjusticeproject.org/rule-of-law-index/" target="_blank" rel="noopener">WJP Rule of Law</a> — 143 countries × 8 factors (Fundamental Rights, Justice, Corruption) with citizen surveys (CC-BY)</li>
                <li><a href="https://www.constituteproject.org/" target="_blank" rel="noopener">Constitute Project</a> — Full text of all constitutions worldwide, REST + RDF (UT Austin, free)</li>
                <li><a href="https://webaim.org/projects/million/" target="_blank" rel="noopener">WebAIM Million</a> — Annual accessibility audit of Top-1M websites (WAVE engine, Free for Research)</li>
                <li><a href="https://database.espon.eu/" target="_blank" rel="noopener">ESPON</a> — EU territorial indicators, NUTS-2 urban/rural comparisons (free, ESPON programme)</li>
                <li><a href="https://thearda.com/" target="_blank" rel="noopener">ARDA</a> — Association of Religion Data Archives: 1,400+ quantitative religion statistics datasets (Public-Use)</li>
                <li><a href="https://epub.oeaw.ac.at/" target="_blank" rel="noopener">ÖAW EPUB.OEAW</a> — Austrian Academy of Sciences Open-Access research publications since 2006, OAI-PMH standard</li>
                <li><a href="https://ucdp.uu.se/" target="_blank" rel="noopener">UCDP</a> — Uppsala Conflict Data Program (GED v25.1 Geo-Events + UCDP/PRIO Armed Conflict Dataset); academic gold standard for battle-deaths statistics (CC-BY 4.0)</li>
                <li><a href="https://www.geonames.org/" target="_blank" rel="noopener">GeoNames</a> — 11+ million geographic names worldwide (Wikipedia linking, postal codes, geocoordinates); complementary to OSM Nominatim (CC-BY 4.0)</li>
                <li><a href="https://dp.la/" target="_blank" rel="noopener">DPLA</a> — Digital Public Library of America: 50+ million items (manuscripts, images, books, audio/video) from US libraries/museums/archives (DPLA-permissive)</li>
                <li><a href="https://fred.stlouisfed.org/" target="_blank" rel="noopener">FRED</a> — Federal Reserve Bank of St. Louis: 800,000+ US economic time series (CPI, UNRATE, GDP, Fed Funds Rate); free API key (Public Domain)</li>
                <li><a href="https://www.imf.org/en/Data" target="_blank" rel="noopener">IMF</a> — International Monetary Fund: World Economic Outlook (WEO) + Financial Soundness Indicators; via DBnomics mirror as robust primary path after 2024 URN restructure</li>
                <li><a href="https://ilostat.ilo.org/" target="_blank" rel="noopener">ILOSTAT</a> — International Labour Organization Statistics: global labour market data (world unemployment rate, child labour, gender pay gap, working poor) (CC BY 4.0)</li>
                <li><a href="https://www.eba.europa.eu/risk-and-data-analysis/risk-analysis/risk-dashboard" target="_blank" rel="noopener">EBA Risk Dashboard</a> — European Banking Authority: quarterly EU/EEA banking-sector indicators (CET1, NPL, Tier-1/2 ratio, liquidity) Q4 2024 – Q4 2025</li>
                <li><a href="https://www.internal-displacement.org/" target="_blank" rel="noopener">IDMC</a> — Internal Displacement Monitoring Centre: global internal displacement 200+ countries (conflict + climate), daily updates (CC BY 4.0)</li>
                <li><a href="https://www.cepii.fr/CEPII/en/bdd_modele/" target="_blank" rel="noopener">CEPII BACI</a> — bilateral trade at HS-6 product level, ~200 countries since 1995 (via DBnomics mirror, Etalab Open Licence 2.0)</li>
                <li><a href="https://www.oenb.at/en/Statistics/" target="_blank" rel="noopener">OeNB SDMX</a> — Austrian National Bank banking statistics (consumer credit, housing loans, deposits) via ECB-Direct SDMX (March 2026 freshness)</li>
                <li><a href="https://www.parlgov.org/" target="_blank" rel="noopener">ParlGov</a> — Parliaments & Governments Database (EU + OECD 1900-2024): election results + government coalitions + party positions</li>
                <li><a href="https://wid.world/" target="_blank" rel="noopener">WID.world</a> — World Inequality Database: top-1%/10%/bottom-50% wealth/income shares, 175+ countries since 1980 (Piketty/Saez/Zucman)</li>
                <li><a href="https://www.systemicpeace.org/polityproject.html" target="_blank" rel="noopener">Polity 5</a> — Center for Systemic Peace: 167 countries regime typology (-10 to +10) since 1800; classic democracy index complementing V-Dem</li>
                <li><a href="https://www.nber.org/papers" target="_blank" rel="noopener">NBER</a> — National Bureau of Economic Research: Working Papers in Labor / Macro / Finance / Public Economics, RSS + JSON API, highest academic standard</li>
                <li><a href="https://cara.georgetown.edu/" target="_blank" rel="noopener">CARA</a> — Center for Applied Research in the Apostolate (Georgetown): global Catholic demographics (vocations, parish data, Vatican Annuarium statistics)</li>
            </ul>
            <h3>Fact-Checking Networks</h3>
            <ul>
                <li><a href="https://www.google.com/factcheck/tools" target="_blank" rel="noopener">DataCommons / ClaimReview</a> — Google Fact Check Tools</li>
                <li><a href="https://gadmo.eu/" target="_blank" rel="noopener">GADMO</a> — German-Austrian Digital Media Observatory</li>
                <li><a href="https://euvsdisinfo.eu/" target="_blank" rel="noopener">EUvsDisinfo</a> — EU database against disinformation</li>
                <li><a href="https://efcsn.com/" target="_blank" rel="noopener">EFCSN</a> — European Fact-Checking Standards Network</li>
            </ul>
        `,

        // Austria Edition (proper noun "Österreich Edition" kept in German; subtitle translated)
        austria_edition_link: "🇦🇹 Österreich Edition — view all Austrian data sources",
        austria_html: `
            <h2>🇦🇹 Österreich Edition</h2>
            <p>Evidora puts a special focus on Austrian data sources. For claims with an Austrian context, these sources are queried preferentially and clearly labelled.</p>

            <h3>Primary Austrian sources</h3>
            <ul>
                <li><strong><a href="https://data.statistik.gv.at/" target="_blank" rel="noopener">Statistik Austria — Open Government Data</a></strong> (CC BY 4.0) — currently 7 datasets integrated:
                    <ul>
                        <li>Consumer Price Index (CPI/VPI, base 2020, monthly, COICOP categories)</li>
                        <li>Health expenditure (SHA methodology, 1995–2024)</li>
                        <li>Weekly mortality (including excess-mortality baseline 2015–2019)</li>
                        <li>National accounts / GDP (ESA 2010, 1995–2025)</li>
                        <li>Migration statistics &amp; naturalisations (federal-state detail)</li>
                        <li>Labour market / Labour Force Survey (ILO unemployment rate, NUTS2 × age/sex)</li>
                        <li>Poverty &amp; inequality (EU-SILC: AROPE, Gini, S80/S20)</li>
                    </ul>
                </li>
                <li><strong><a href="https://www.parlament.gv.at/recherchieren/open-data/" target="_blank" rel="noopener">Parlament.gv.at — Open Data</a></strong> — National Council seat shares and parliamentary data</li>
                <li><strong><a href="https://data.hub.geosphere.at/" target="_blank" rel="noopener">GeoSphere Austria — Data Hub</a></strong> (CC BY 4.0) — station measurements for the nine federal-state capitals (Vienna, Salzburg, Innsbruck, Graz, Linz, Klagenfurt, Bregenz, Eisenstadt, St. Pölten), annual mean air-temperature values with WMO reference period 1991–2020 and linear trend</li>
                <li><strong><a href="https://www.basg.gv.at/marktbeobachtung/amtliche-nachrichten" target="_blank" rel="noopener">BASG — Austrian Medicines and Medical Devices Agency</a></strong> — RSS feed of official notices on medicine recalls, batch withdrawals, safety information (DHPC), and medical device warnings. Triggered only for pharmacological claims with Austrian context</li>
                <li><strong><a href="https://www.ris.bka.gv.at/" target="_blank" rel="noopener">RIS — Federal Legal Information System</a></strong> — live search of the Federal Law Gazette (Bundesgesetzblatt) via the official BKA API. Per result: short title, full title, BGBl number, publication date, and stable ELI (European Legislation Identifier) URL. If a claim names a law and a year, the law's official list of amendments adds the date on which the National Council passed the change. Triggered only for legal claims with Austrian context and an extractable search term. Caveat: BGBl publications are publication events, not the consolidated current text</li>
                <li><strong><a href="https://www.bmi.gv.at/411/Alle_Volksbegehren_der_zweiten_Republik.aspx" target="_blank" rel="noopener">BMI — Popular Initiatives of the Second Republic</a></strong> — full list of all Austrian federal popular initiatives (Volksbegehren) since 1964 (Federal Ministry of the Interior, Department III/6 — Electoral Affairs). Per entry: year, subject, signing period, valid signatures, turnout in %, rank, and initiator/support. Search by word overlap and "top" mode (most successful / highest turnout / most recent / earliest). Triggered only on Austrian context or a known initiative name. Caveat: federal initiatives only — state-level initiatives are not covered; popular initiative ≠ referendum ≠ public consultation</li>
                <li><strong><a href="https://www.bmi.gv.at/412/start.aspx" target="_blank" rel="noopener">BMI — Election Results (Federal Electoral Commission)</a></strong> — federal results of all Austrian federal-level elections since 1986/1996: 12 National Council elections (1986–2024), 5 Federal Presidential elections (1998–2022), 7 European Parliament elections (1996–2024). Per election: full party names, short codes, votes, percentage, and seats (where available). Triggered only on explicit election type + Austrian context, or on party/candidate + year + Austria. Caveats: federal-level results only (no state/constituency breakdown); BPW 2016 entry covers only the re-run on 4 December 2016; no election forecasts, no political evaluation of parties or candidates</li>
                <li><strong><a href="https://www.parlament.gv.at/recherchieren/open-data/daten-und-lizenz/beschluesse" target="_blank" rel="noopener">Austrian Parliament — Voting Records (Open Data)</a></strong> — club-specific voting behaviour for National Council decisions since legislative period XXVI (2017), currently ~1,260 motions with voting data. Per motion: date, subject, document type (RV/A/BUA/BRA), 3rd-reading outcome, and which clubs voted for/against (e.g. ÖVP, SPÖ, FPÖ, GRÜNE, NEOS). Enables fact-checking statements like "FPÖ was the only opposition vote on X" or "Who voted for Y in 2023?". Triggered on voting keywords + Austrian context. Caveats: National Council only (no Bundesrat); since 2017 only (older records missing); only DOKTYP RV/A/BUA/BRA (petitions and Volksbegehren proceedings are tracked separately). No political evaluation of club behaviour — vote distribution only</li>
            </ul>

            <h3>Fact-checking partners with AT coverage</h3>
            <ul>
                <li><a href="https://faktencheck.apa.at/" target="_blank" rel="noopener">APA-Faktencheck</a> — Austrian Press Agency (via GADMO feed)</li>
                <li><a href="https://www.mimikama.at/" target="_blank" rel="noopener">Mimikama</a> — Austrian association against online disinformation (via GADMO feed)</li>
                <li><a href="https://gadmo.eu/" target="_blank" rel="noopener">GADMO</a> — German-Austrian Digital Media Observatory</li>
            </ul>

            <h3>International sources with Austrian data</h3>
            <p>The following international sources also provide Austria-specific data and are used for AT claims:</p>
            <ul>
                <li>Eurostat — EU statistics including Austrian data</li>
                <li>WHO Europe (HFA) — health data for Austria</li>
                <li>OECD — economic and social data</li>
                <li>ECB — financial and interest-rate data</li>
                <li>OWID / World Bank — global time series with AT filter</li>
            </ul>

            <p style="margin-top: 20px; font-size: 0.85rem; color: #6b7280;">The Österreich Edition is a content focus, not a separate version — all European and scientific sources remain fully available. For a complete list of sources, see &bdquo;<a href="#" onclick="closeModal(event); openModal('sources', event)">Sources</a>&ldquo;.</p>
        `,

        // Imprint
        imprint_html_configured: `
            <h2>Legal Notice</h2>
            <h3>Information pursuant to § 5 ECG (Austrian E-Commerce Act)</h3>
            <p><strong>{name}</strong></p>
            <p>{location}</p>
            <p>Email: {email}</p>
            <h3>Liability for content</h3>
            <p>The results of Evidora are generated automatically and do not constitute an editorial assessment. No guarantee is given for the accuracy, completeness, or timeliness of the results.</p>
            <h3>Liability for links</h3>
            <p>Evidora links to external sources (PubMed, WHO, EMA, etc.). The respective operators are solely responsible for their content.</p>
        `,
        privacy_controller_unconfigured: "the operator of this instance (details in the legal notice)",
        imprint_html_unconfigured: `
            <h2>Legal Notice</h2>
            <p>The operator of this instance has not yet configured a legal notice.</p>
            <p>If you are running this instance, set the following environment variables in your <code>.env</code> file:</p>
            <ul>
                <li><code>IMPRESSUM_NAME</code> — Your name</li>
                <li><code>IMPRESSUM_EMAIL</code> — Your email address</li>
                <li><code>IMPRESSUM_LOCATION</code> — Your location</li>
            </ul>
        `,

        // Disclaimer
        disclaimer_page_html: `
            <h2>Disclaimer</h2>

            <h3>1. Automated service</h3>
            <p>Evidora is an automated fact-checking tool. Results are generated by a language model (LLM) based on public data sources. <strong>They do not constitute an editorial, scientific, or legal assessment.</strong></p>

            <h3>2. No warranty</h3>
            <p>No guarantee is given for the accuracy, completeness, or timeliness of the displayed results. Incorrect assessments are possible, particularly for:</p>
            <ul>
                <li>Ambiguous or complex claims</li>
                <li>Topics outside the covered data sources</li>
                <li>Current events not yet captured in the sources</li>
            </ul>

            <h3>3. Not a basis for decisions</h3>
            <p>Evidora's results should <strong>not be used as the sole basis</strong> for personal, medical, financial, or political decisions. When in doubt, consult professional sources or experts.</p>

            <h3>4. External data sources</h3>
            <p>Evidora forwards search queries to external APIs (including PubMed, WHO, EMA, Eurostat, ECB, UNHCR, EEA, ECDC, Copernicus, Google Fact Check). Evidora assumes no responsibility for their availability, accuracy, or completeness.</p>
            <p>Depending on the configuration, AI analysis is performed locally (Ollama) or via the <strong>Mistral Cloud API</strong> (EU servers, Paris). See <a href="#" onclick="openModal('privacy', event)">Privacy Policy</a> for details.</p>

            <h3>5. Open Source</h3>
            <p>The software is provided under the MIT License — <strong>"as is", without warranty of any kind</strong>. See <a href="https://opensource.org/licenses/MIT" target="_blank" rel="noopener">MIT License</a> for details.</p>
        `,

        // Privacy
        privacy_html: `
            <h2>Privacy Policy</h2>

            <h3>1. Overview</h3>
            <p>Protecting your data is important to us. This page explains what data is processed — and what is not.</p>
            <p>Controller responsible for the processing: {verantwortlich}</p>
            <p>Our server is hosted by Hetzner Online GmbH (Industriestraße 25, 91710 Gunzenhausen, Germany) in a data centre in Nuremberg.</p>

            <h3>2. What we do NOT do</h3>
            <ul>
                <li>No cookies (neither tracking nor advertising cookies)</li>
                <li>No user accounts or registration</li>
                <li>No analytics tools (no Google Analytics etc.)</li>
                <li>No sharing of data with third parties for advertising</li>
                <li>No permanent storage of your inputs on our servers</li>
                <li>No IP addresses in our access and application logs</li>
            </ul>

            <h3>3. What data is processed</h3>

            <h4>a) Your claim</h4>
            <p>Your claim is sent to our server and checked there. For the AI analysis, our server transmits it to the API of <strong>Mistral AI</strong> (Paris, France). Mistral processes this data in the EU and, according to its own statements, keeps API inputs and outputs for 30 days for abuse monitoring (<a href="https://legal.mistral.ai/terms/privacy-policy/" target="_blank" rel="noopener">Mistral's privacy policy</a>). In our Mistral account settings, the use of our API calls for training the models is switched off; so-called Labs models, to which this does not apply, are not enabled.</p>
            <p>On our server, your claim is <strong>not stored permanently</strong>: so that the same question is not checked twice, the claim, the search terms derived from it and its result stay in memory for up to 30 minutes after the check and are then discarded, as they are whenever the service restarts.</p>

            <h4>b) External source queries</h4>
            <p>To verify facts, our server sends <strong>search terms</strong> derived from your claim to public services that Evidora queries live — among others:</p>
            <ul>
                <li>Google Fact Check Tools (Google, USA) — existing fact checks</li>
                <li>PubMed, MedlinePlus and ClinicalTrials.gov (U.S. National Library of Medicine, USA) — medical studies and information</li>
                <li>Europe PMC (EMBL-EBI, United Kingdom) — biomedical literature</li>
                <li>Semantic Scholar (Allen Institute for AI, USA), OpenAlex (OurResearch, USA) and Crossref — scholarly literature</li>
                <li>Wikipedia and Wikidata (Wikimedia Foundation, USA) — reference works</li>
                <li>Europeana (EU) — cultural heritage</li>
                <li>CDC Open Data (USA) and WHO — health data</li>
                <li>Mimikama (Austria) — fact checks</li>
                <li>GeoNames and OpenStreetMap Nominatim — place names only</li>
            </ul>
            <p>The requests are made by our server, not by your browser: your IP address is not transmitted. If your claim names a person, that name may be sent to these services as a search term. Many other sources are stored as datasets on our server and receive no request. These services are subject to their own privacy policies.</p>

            <h4>c) Data stored in your browser</h4>
            <p>In your browser's <strong>localStorage</strong> we store your chosen language (DE/EN) and your last 10 checks (claim, result, date), so you can open them again under “Recent checks”. Both stay on your device and are not sent to the server. You can delete the history with “Clear history”. These are not cookies.</p>

            <h4>d) Server logs</h4>
            <p>Our server keeps these logs:</p>
            <ul>
                <li><strong>Web server access log:</strong> time, request method, requested path without parameters, protocol, status code, size and duration of the response. No IP address, no user agent, no referring page. Deleted after 31 days at the latest.</li>
                <li><strong>Checking service log:</strong> error messages, request category, queried sources and their number of hits, result and confidence, and the usage of the AI calls. Words of your claim and of the search terms derived from it are made unrecognisable before writing; numbers, words shorter than four letters, common filler words and terms a source derives from your claim by itself (such as a synonym) remain. Deleted after 31 days at the latest.</li>
                <li><strong>Web server error log:</strong> in case of technical errors it contains your IP address, the requested address and an error description. Deleted after 8 days at the latest.</li>
            </ul>
            <p>In addition, the container software keeps the output of the web server and the checking service (without IP addresses, with claims made unrecognisable) until the respective service is updated, at most 100 MB per service. For quality assurance we also count how often certain internal checking rules apply (date, result, topic of the fact) — without the claim and without an IP address.</p>
            <p>To allow at most 10 checks per minute, the checking service keeps in memory a token derived from your IP address, not the IP address itself. The key for this exists only in memory and is created anew at every restart. The token is deleted at the latest 90 seconds after your last check; the checking service does not write it to files or logs.</p>

            <h4>e) Shared links and reports</h4>
            <p>A shared link carries the claim after the # sign. Your browser does not transmit this part to our server. If you report a result with “Report result”, your email program opens with the claim and the result; if you send the email, we receive your email address and its content. We use both only to handle the report, keep the email until the report has been handled, and delete it afterwards.</p>

            <h3>4. Legal basis</h3>
            <p>Processing is based on Art. 6(1)(f) GDPR (legitimate interest: providing and securing the service). We store personal data only in the web server error log (IP address, at most 8 days) and, if you write to us, your email. For this data you have the rights under Art. 15 to 21 GDPR, in particular access, erasure and objection, as well as the right to lodge a complaint with the data protection authority.</p>

            <h3>5. Data Sources & Licenses</h3>
            <p>Evidora uses only publicly accessible data sources. These are the main ones with their terms of use; more are listed under “Sources”:</p>
            <ul>
                <li><strong>PubMed / NCBI</strong> — public database of the U.S. National Library of Medicine. Used per <a href="https://www.ncbi.nlm.nih.gov/home/about/policies/" target="_blank" rel="noopener">NCBI Policies</a></li>
                <li><strong>WHO GHO</strong> — open health data by the World Health Organization. <a href="https://www.who.int/about/policies/publishing/copyright" target="_blank" rel="noopener">WHO Copyright Policy</a></li>
                <li><strong>EMA</strong> — open medication data by the European Medicines Agency; reuse permitted with acknowledgement of the source. <a href="https://www.ema.europa.eu/en/about-us/legal-notice" target="_blank" rel="noopener">EMA Legal Notice</a></li>
                <li><strong>EFSA</strong> — scientific opinions by the European Food Safety Authority via CrossRef/EFSA Journal. <a href="https://www.efsa.europa.eu/en/about/legal" target="_blank" rel="noopener">EFSA Legal Notice</a></li>
                <li><strong>Copernicus CDS</strong> — climate data by ECMWF/EU. <a href="https://cds.climate.copernicus.eu/datasets" target="_blank" rel="noopener">Copernicus Licence</a></li>
                <li><strong>Eurostat</strong> — open EU statistics; reuse permitted with acknowledgement of the source. <a href="https://ec.europa.eu/eurostat/web/main/help/copyright-notice" target="_blank" rel="noopener">Eurostat Copyright</a></li>
                <li><strong>ECB</strong> — key interest rates, exchange rates and money supply by the European Central Bank. <a href="https://data.ecb.europa.eu/help/api/overview" target="_blank" rel="noopener">ECB Data Portal</a></li>
                <li><strong>UNHCR</strong> — refugee and asylum statistics by the UN Refugee Agency. <a href="https://www.unhcr.org/refugee-statistics/" target="_blank" rel="noopener">UNHCR Refugee Data</a></li>
                <li><strong>EEA</strong> — environmental data by the European Environment Agency. <a href="https://www.eea.europa.eu/en/legal-notice" target="_blank" rel="noopener">EEA Legal Notice</a></li>
                <li><strong>ECDC</strong> — surveillance data by the European Centre for Disease Prevention and Control. <a href="https://www.ecdc.europa.eu/en/copyright" target="_blank" rel="noopener">ECDC Copyright</a></li>
                <li><strong>Statistik Austria</strong> — Austrian official statistics (CC BY 4.0). <a href="https://data.statistik.gv.at/" target="_blank" rel="noopener">Statistik Austria OGD</a></li>
                <li><strong>GeoSphere Austria</strong> — climate station data by the Federal Institute for Meteorology (CC BY 4.0). <a href="https://data.hub.geosphere.at/" target="_blank" rel="noopener">GeoSphere Data Hub</a></li>
                <li><strong>BASG</strong> — official notices by the Austrian Federal Office for Safety in Health Care (public domain, § 7 UrhG-AT). <a href="https://www.basg.gv.at/marktbeobachtung/amtliche-nachrichten" target="_blank" rel="noopener">BASG Official Notices</a></li>
                <li><strong>RIS</strong> — Federal Legal Information System (Federal Chancellery) via its Open Data interface (CC BY 4.0). <a href="https://www.ris.bka.gv.at/UI/Ogd.aspx" target="_blank" rel="noopener">RIS Open Data</a></li>
                <li><strong>BMI Popular Initiatives</strong> — official list of all Austrian federal popular initiatives (Volksbegehren) of the Second Republic (Federal Ministry of the Interior, Department III/6 — Electoral Affairs; public domain, § 7 UrhG-AT). <a href="https://www.bmi.gv.at/411/Alle_Volksbegehren_der_zweiten_Republik.aspx" target="_blank" rel="noopener">BMI Popular Initiatives</a></li>
                <li><strong>BMI Elections / Federal Electoral Commission</strong> — official federal results of all Austrian federal-level elections (National Council, Federal Presidential, European Parliament; public domain, § 7 UrhG-AT). <a href="https://www.bmi.gv.at/412/start.aspx" target="_blank" rel="noopener">BMI Elections</a></li>
                <li><strong>Austrian Parliament Voting Records</strong> — club voting behaviour on National Council decisions, via the Parliament's Open Data portal (CC BY 4.0). <a href="https://www.parlament.gv.at/recherchieren/open-data/" target="_blank" rel="noopener">Parlament Open Data</a></li>
                <li><strong>AT Factbook</strong> — curated Austrian fact records from official primary sources (Vienna school authority on religious affiliations in compulsory schools; Federal Ministry of Finance subsidy report; Statistik Austria ESA-2010 subsidy ratio; Social Ministry on minimum income and pension adjustment; E-Control on energy tariffs; AT-specific counter-topics for misinformation like 22-Mio-treatments, naturalized citizens' benefits and mobile-phone-cancer). Manually maintained; complements Austrian statistics for which no public API exists.</li>
                <li><strong>BKA PKS</strong> — Austrian Police Crime Statistics + Drug Crime Report (statically curated from annual BKA PDF reports; 2024 main report with suspect demographics, Vienna district statistics, clearance rate, drug crime trends).</li>
                <li><strong>DACH Factbook</strong> — curated German and Swiss fact records for tabloid misinformation (BAMF asylum statistics, German Bürgergeld + ifo/DGB counter, GEG heating law + RWI counter, Swiss AHV reform + supplementary benefits, IPCC/WHO counters for climate and cancer misinformation, CORRECTIV counters for AfD statements).</li>
                <li><strong>Cochrane Reviews</strong> — systematic reviews via PubMed (highest level of medical evidence)</li>
                <li><strong>GADMO fact-checks</strong> — German-language fact-checks (APA). <a href="https://gadmo.eu" target="_blank" rel="noopener">GADMO</a></li>
                <li><strong>EFCSN fact-checkers</strong> — via <a href="https://developers.google.com/fact-check/tools/api" target="_blank" rel="noopener">Google Fact Check Tools API</a> (ClaimReview data from Correctiv, AFP, dpa and others)</li>
            </ul>
            <p>Search icon: <a href="https://github.com/google/material-design-icons" target="_blank" rel="noopener">Google Material Design Icons</a> (Apache 2.0 License).</p>
        `,
    },

    fr: {
        // Méta
        page_title: "Evidora.eu — Vérification des faits",
        tagline: "Vérification des faits européenne contre les fake news",

        // Recherche
        placeholder: 'Saisir une affirmation, p.ex. "Les vaccins causent l\'autisme"',
        search_btn: "Vérifier",
        hint_health: "Santé",
        hint_climate: "Climat",
        hint_economy: "Économie",
        hint_education: "Éducation",
        hint_migration: "Migration",
        hint_gender: "Égalité",
        examples_label: "Ou essayez directement :",
        example_claims: [
            { icon: "💉", text: "Les vaccins causent l'autisme." },
            { icon: "🌡️", text: "2024 a été l'année la plus chaude jamais enregistrée mondialement." },
            { icon: "📡", text: "Le cancer est principalement causé par les ondes des téléphones portables." },
            { icon: "✨", text: "Les cristaux comme le quartz rose ont des énergies de guérison." },
            { icon: "🌙", text: "La pleine lune affecte significativement le sommeil." },
            { icon: "🔮", text: "L'astrologie peut prédire le caractère d'une personne." },
            { icon: "⚛️", text: "Le nucléaire a le moins de morts par térawattheure parmi les sources d'électricité." },
            { icon: "🚭", text: "Les e-cigarettes sont totalement inoffensives pour les adolescents." },
            { icon: "📚", text: "Le redoublement aide démontrablement les élèves à apprendre." },
            { icon: "🤖", text: "ChatGPT rend les élèves stupides et ruine leurs capacités d'écriture." },
            { icon: "💰", text: "L'inflation officielle est bien plus basse que l'inflation réelle." },
            { icon: "🚗", text: "Les voitures électriques ont un pire bilan CO₂ que les thermiques." },
            { icon: "🐟", text: "Les poissons rouges n'ont qu'une mémoire de 3 secondes." },
            { icon: "🦇", text: "Les chauves-souris sont aveugles." },
            { icon: "🇪🇺", text: "La majorité des Allemands veut quitter l'UE." },
            { icon: "🌍", text: "Le Sahara est le plus grand désert du monde." },
        ],
        beta_notice: "Ce projet est en développement actif.",
        beta_notice_online: "Ce projet est en développement actif. L'analyse IA de cette version en ligne se fait via l'API Mistral Cloud (serveurs UE, Paris).",

        // Chargement
        loading_analyze: "Analyse de l'affirmation...",
        loading_search: "Recherche dans les sources...",
        loading_synthesize: "Création de l'évaluation...",
        step_analyze: "Analyse de l'affirmation",
        step_search: "Recherche des sources",
        step_synthesize: "Génération du résultat",

        // Verdicts
        verdict_true: "Vrai",
        verdict_mostly_true: "Majoritairement vrai",
        verdict_mixed: "Mitigé",
        verdict_mostly_false: "Majoritairement faux",
        verdict_false: "Faux",
        verdict_unverifiable: "Non vérifiable",

        // Couverture des sources
        source_coverage: "Couverture des sources :",
        source_coverage_detail: "{with} sources sur {total} ont fourni des résultats",
        source_coverage_low: "Faible couverture des sources — verdict basé sur peu de sources. À interpréter avec prudence.",
        source_coverage_single: "Une seule source a fourni des résultats. Le verdict est donc peu robuste.",
        source_coverage_none: "Aucune source n'a fourni de résultats. L'affirmation n'a pas pu être vérifiée.",
        source_pack_tooltip: "Pack consensus curé — sources de référence vérifiées méthodologiquement (agences, revues Cochrane, études peer-reviewed)",
        source_live_tooltip: "Résultat API en direct — recherche en ligne actuelle dans cette source",
        source_miss_tooltip: "Source interrogée mais sans résultats pertinents",
        source_pack_label: "Curé",
        confidence_pack_boost: "{packs} source(s) consensus curée(s) trouvée(s) — certitude méthodologique renforcée.",

        // Preuves
        confidence: "Confiance :",
        confidence_tooltip: "La confiance indique à quel point le modèle IA est sûr de son évaluation — basée sur la force objective des sources. Très élevée (≥95%) : 5+ sources peer-reviewed concordantes. Élevée (85-94%) : 3-5 sources fortes. Moyenne (70-84%) : 1-2 sources fortes ou désaccord méthodologique (p.ex. IARC vs EFSA sur le glyphosate). Limitée (50-69%) : résultats contradictoires, verdict souvent 'mitigé'. Faible (<50%) : peu de preuves, verdict souvent 'non vérifiable'. La confiance est plafonnée selon le nombre de sources et la force des preuves pour compenser la surassurance des LLM.",
        evidence_title: "Preuves",
        strength_strong: "Forte",
        strength_moderate: "Moyenne",
        strength_weak: "Faible",
        sources_title: "Sources en détail",
        source_fallback: "Source",
        link_tot: "Lien plus accessible",

        // Erreurs
        error_title: "Erreur",
        error_retry: "Réessayer",
        error_server: "Erreur serveur",
        error_claim_too_short: "Affirmation trop courte — veuillez saisir au moins 2 mots.",
        error_claim_too_long: "Affirmation trop longue (max. 500 caractères).",
        error_claim_empty: "L'affirmation ne doit pas être vide.",
        error_rate_limit: "Trop de requêtes. Veuillez patienter un moment.",
        error_credits_exhausted: "L'API Mistral n'a temporairement plus de crédits. Veuillez réessayer plus tard.",
        error_synth_failed: "Erreur lors de la génération du résultat. Veuillez réessayer.",
        error_analyze_failed: "Erreur lors de l'analyse de l'affirmation. Veuillez réessayer.",

        // Disclaimer
        disclaimer_title: "Avertissement",
        disclaimer_text: "Ceci est une vérification automatique et ne remplace pas une rédaction professionnelle de fact-checking. Vérifiez les sources indiquées vous-même.",
        nuance_title: "Nuance",

        // Historique
        history_title: "Historique",
        history_empty: "Aucun fact-check encore effectué.",
        history_clear: "Effacer l'historique",

        // PDF / Partage
        export_pdf: "Exporter en PDF",
        share_link: "Lien à partager",
        share_link_copied: "Lien copié !",

        // Disclaimer / Légal
        impressum_title: "Mentions légales",
        impressum_intro_li: "Disponible en allemand. Pour les questions juridiques, veuillez utiliser la version allemande.",

        privacy_title: "Confidentialité",
        privacy_intro: "Disponible en allemand. Pour les questions juridiques, veuillez utiliser la version allemande.",

        // À propos
        about_title: "À propos d'Evidora",
        about_intro: "Service européen de fact-checking, soutenu par plus de 50 sources scientifiques et institutionnelles, avec des modèles IA hébergés en UE (Mistral Cloud, Paris).",

        // UI-Strings (ergänzt 2026-07-07, Audit #7 — vorher DE-Fallback)
        chars_remaining: "caractères restants",
        tips_btn: "Conseils",
        tips_motto: "« Ce qui peut être dit peut être dit clairement. » — Wittgenstein",
        tips_1: "<strong>Soyez précis :</strong> « Les vaccins sont dangereux » → « Les vaccins à ARNm augmentent le risque d'infarctus »",
        tips_2: "<strong>Indiquez chiffres et période :</strong> « L'inflation est élevée » → « L'inflation dans l'UE a dépassé 5 % en 2024 »",
        tips_3: "<strong>Une affirmation par vérification :</strong> ne combinez pas plusieurs énoncés dans une même phrase.",
        tips_4: "<strong>Omettez la source :</strong> « Selon Twitter... » → saisissez simplement l'affirmation elle-même.",
        claim_display_label: "Affirmation vérifiée",
        error_empty: "L'affirmation ne peut pas être vide.",
        disclaimer_default: "Ceci est une vérification automatique et ne remplace pas une rédaction professionnelle de fact-checking.",
        btn_export_pdf: "Enregistrer en PDF",
        btn_share: "Copier le lien",
        share_copied: "Lien copié !",
        toast_pdf: "Préparation du PDF …",
        toast_link_copied: "Lien copié dans le presse-papiers.",
        toast_link_failed: "Impossible de copier le lien.",
        toast_mail_opened: "Ouverture de votre client de messagerie.",
        btn_report: "Signaler le résultat",
        report_subject: "Résultat erroné",
        report_claim: "Affirmation",
        report_verdict: "Évaluation",
        report_summary: "Résumé",
        report_reason: "Qu'est-ce qui ne va pas dans le résultat ? (veuillez décrire)",
        dev_notice: "Ce projet est en développement actif. L'analyse IA de cette version en ligne utilise l'API Mistral Cloud (serveurs UE, Paris).",
        footer_main: "Evidora.eu — Fact-check européen",
        footer_note: "Vérification automatique — ne remplace pas une rédaction professionnelle de fact-checking",
        footer_opensource: "Open source sur GitHub",
        privacy_link: "Confidentialité",
        imprint_link: "Mentions légales",
        sources_link: "Sources",
        disclaimer_link: "Avertissement",
        austria_edition_link: "🇦🇹 Österreich Edition — voir toutes les sources autrichiennes",
        // Rechtstexte bleiben Deutsch (rechtlich maßgeblich); Hinweis-Banner:
        legal_lang_notice: "Ce document juridique n'est disponible qu'en allemand (version juridiquement contraignante).",
    },

    it: {
        // Meta
        page_title: "Evidora.eu — Verifica dei fatti",
        tagline: "Verifica europea dei fatti contro le fake news",

        // Ricerca
        placeholder: 'Inserisci un\'affermazione, es. "I vaccini causano l\'autismo"',
        search_btn: "Verifica",
        hint_health: "Salute",
        hint_climate: "Clima",
        hint_economy: "Economia",
        hint_education: "Istruzione",
        hint_migration: "Migrazione",
        hint_gender: "Parità",
        examples_label: "O prova subito:",
        example_claims: [
            { icon: "💉", text: "I vaccini causano l'autismo." },
            { icon: "🌡️", text: "Il 2024 è stato l'anno più caldo mai registrato a livello globale." },
            { icon: "📡", text: "Il cancro è causato principalmente dalle radiazioni dei cellulari." },
            { icon: "✨", text: "Le pietre come il quarzo rosa hanno energie curative." },
            { icon: "🌙", text: "La luna piena influenza il sonno delle persone in modo dimostrabile." },
            { icon: "🔮", text: "L'astrologia può predire il carattere di una persona." },
            { icon: "⚛️", text: "Il nucleare ha il minor numero di morti per terawattora tra le fonti elettriche." },
            { icon: "🚭", text: "Le sigarette elettroniche sono completamente innocue per gli adolescenti." },
            { icon: "📚", text: "La bocciatura aiuta dimostrabilmente gli studenti a imparare." },
            { icon: "🤖", text: "ChatGPT rende gli studenti stupidi e rovina le loro capacità di scrittura." },
            { icon: "💰", text: "L'inflazione ufficiale è molto più bassa di quella reale." },
            { icon: "🚗", text: "Le auto elettriche hanno un bilancio CO₂ peggiore dei motori a combustione." },
            { icon: "🐟", text: "I pesci rossi hanno solo 3 secondi di memoria." },
            { icon: "🦇", text: "I pipistrelli sono ciechi." },
            { icon: "🇪🇺", text: "La maggioranza dei tedeschi vuole uscire dall'UE." },
            { icon: "🌍", text: "Il Sahara è il deserto più grande del mondo." },
        ],
        beta_notice: "Questo progetto è in sviluppo attivo.",
        beta_notice_online: "Questo progetto è in sviluppo attivo. L'analisi IA di questa versione online avviene tramite l'API Mistral Cloud (server UE, Parigi).",

        // Caricamento
        loading_analyze: "Analisi dell'affermazione...",
        loading_search: "Ricerca tra le fonti...",
        loading_synthesize: "Creazione della valutazione...",
        step_analyze: "Analisi dell'affermazione",
        step_search: "Ricerca delle fonti",
        step_synthesize: "Generazione del risultato",

        // Verdetti
        verdict_true: "Vero",
        verdict_mostly_true: "Per lo più vero",
        verdict_mixed: "Misto",
        verdict_mostly_false: "Per lo più falso",
        verdict_false: "Falso",
        verdict_unverifiable: "Non verificabile",

        // Copertura delle fonti
        source_coverage: "Copertura delle fonti:",
        source_coverage_detail: "{with} fonti su {total} hanno restituito risultati",
        source_coverage_low: "Bassa copertura delle fonti — verdetto basato su poche fonti. Da interpretare con cautela.",
        source_coverage_single: "Solo una fonte ha restituito risultati. Il verdetto è quindi poco robusto.",
        source_coverage_none: "Nessuna fonte ha restituito risultati. L'affermazione non è stata verificabile.",
        source_pack_tooltip: "Pack di consenso curato — fonti di riferimento verificate metodologicamente (agenzie, revisioni Cochrane, studi peer-reviewed)",
        source_live_tooltip: "Risultato API in tempo reale — ricerca online attuale in questa fonte",
        source_miss_tooltip: "Fonte interrogata ma senza risultati pertinenti",
        source_pack_label: "Curato",
        confidence_pack_boost: "{packs} fonte(i) di consenso curate trovate — certezza metodologica rafforzata.",

        // Prove
        confidence: "Affidabilità:",
        confidence_tooltip: "L'affidabilità indica quanto sicuro è il modello IA della sua valutazione — basata sulla forza oggettiva delle fonti. Molto alta (≥95%): 5+ fonti peer-reviewed concordi. Alta (85-94%): 3-5 fonti forti. Media (70-84%): 1-2 fonti forti o disaccordo metodologico (es. IARC vs EFSA sul glifosato). Limitata (50-69%): risultati contraddittori, verdetto spesso 'misto'. Bassa (<50%): poche prove, verdetto spesso 'non verificabile'. L'affidabilità è inoltre limitata in base al numero di fonti e alla forza delle prove per compensare l'eccessiva sicurezza dei LLM.",
        evidence_title: "Prove",
        strength_strong: "Forte",
        strength_moderate: "Media",
        strength_weak: "Debole",
        sources_title: "Fonti in dettaglio",
        source_fallback: "Fonte",
        link_tot: "Link non più raggiungibile",

        // Errori
        error_title: "Errore",
        error_retry: "Riprova",
        error_server: "Errore del server",
        error_claim_too_short: "Affermazione troppo corta — inserisci almeno 2 parole.",
        error_claim_too_long: "Affermazione troppo lunga (max. 500 caratteri).",
        error_claim_empty: "L'affermazione non può essere vuota.",
        error_rate_limit: "Troppe richieste. Attendi un momento.",
        error_credits_exhausted: "L'API Mistral è temporaneamente esaurita. Riprova più tardi.",
        error_synth_failed: "Errore nella generazione del risultato. Riprova.",
        error_analyze_failed: "Errore nell'analisi dell'affermazione. Riprova.",

        // Disclaimer
        disclaimer_title: "Avvertenza",
        disclaimer_text: "Questa è una verifica automatica e non sostituisce una redazione professionale di fact-checking. Verifica le fonti indicate.",
        nuance_title: "Sfumatura",

        // Cronologia
        history_title: "Cronologia",
        history_empty: "Nessun fact-check ancora effettuato.",
        history_clear: "Cancella cronologia",

        // PDF / Condivisione
        export_pdf: "Esporta in PDF",
        share_link: "Link da condividere",
        share_link_copied: "Link copiato!",

        // Legale
        impressum_title: "Note legali",
        impressum_intro_li: "Disponibile in tedesco. Per questioni legali, usa la versione tedesca.",

        privacy_title: "Privacy",
        privacy_intro: "Disponibile in tedesco. Per questioni legali, usa la versione tedesca.",

        // Chi siamo
        about_title: "Su Evidora",
        about_intro: "Servizio europeo di fact-checking, supportato da più di 50 fonti scientifiche e istituzionali, con modelli IA ospitati nell'UE (Mistral Cloud, Parigi).",

        // UI-Strings (ergänzt 2026-07-07, Audit #7 — vorher DE-Fallback)
        chars_remaining: "caratteri rimanenti",
        tips_btn: "Consigli",
        tips_motto: "« Ciò che può essere detto, può essere detto chiaramente. » — Wittgenstein",
        tips_1: "<strong>Sii specifico:</strong> « I vaccini sono pericolosi » → « I vaccini a mRNA aumentano il rischio di infarto »",
        tips_2: "<strong>Indica numeri e periodo:</strong> « L'inflazione è alta » → « Nel 2024 l'inflazione nell'UE ha superato il 5 % »",
        tips_3: "<strong>Un'affermazione per controllo:</strong> non combinare più enunciati in una stessa frase.",
        tips_4: "<strong>Ometti la fonte:</strong> « Secondo Twitter... » → inserisci semplicemente l'affermazione stessa.",
        claim_display_label: "Affermazione verificata",
        error_empty: "L'affermazione non può essere vuota.",
        disclaimer_default: "Questa è una verifica automatica e non sostituisce una redazione professionale di fact-checking.",
        btn_export_pdf: "Salva come PDF",
        btn_share: "Copia link",
        share_copied: "Link copiato!",
        toast_pdf: "Preparazione del PDF …",
        toast_link_copied: "Link copiato negli appunti.",
        toast_link_failed: "Impossibile copiare il link.",
        toast_mail_opened: "Apertura del client di posta.",
        btn_report: "Segnala risultato",
        report_subject: "Risultato errato",
        report_claim: "Affermazione",
        report_verdict: "Valutazione",
        report_summary: "Riepilogo",
        report_reason: "Cosa c'è di sbagliato nel risultato? (descrivi)",
        dev_notice: "Questo progetto è in sviluppo attivo. L'analisi IA di questa versione online utilizza l'API Mistral Cloud (server UE, Parigi).",
        footer_main: "Evidora.eu — Fact-checking europeo",
        footer_note: "Verifica automatica — non sostituisce una redazione professionale di fact-checking",
        footer_opensource: "Open source su GitHub",
        privacy_link: "Privacy",
        imprint_link: "Note legali",
        sources_link: "Fonti",
        disclaimer_link: "Avvertenze",
        austria_edition_link: "🇦🇹 Österreich Edition — vedi tutte le fonti austriache",
        // Rechtstexte bleiben Deutsch (rechtlich maßgeblich); Hinweis-Banner:
        legal_lang_notice: "Questo documento legale è disponibile solo in tedesco (versione giuridicamente vincolante).",
    },
};

let currentLang = localStorage.getItem("evidora-lang") || "de";

function t(key) {
    return (TRANSLATIONS[currentLang] && TRANSLATIONS[currentLang][key]) || TRANSLATIONS.de[key] || key;
}

function setLanguage(lang) {
    currentLang = lang;
    localStorage.setItem("evidora-lang", lang);
    document.documentElement.lang = lang;
    document.title = t("page_title");
    applyTranslations();
    updateLangToggle();
    // Re-render example claims (their text is language-specific)
    if (typeof renderExampleClaims === "function") {
        renderExampleClaims();
    }
}

function applyTranslations() {
    const isOnline = window.location.hostname === "evidora.eu";
    document.querySelectorAll("[data-i18n]").forEach((el) => {
        let key = el.getAttribute("data-i18n");
        // On evidora.eu, use the extended beta notice with data processing info
        if (key === "beta_notice" && isOnline) {
            key = "beta_notice_online";
        }
        // Use innerHTML for tips (contain <strong> tags), textContent for everything else
        if (key.startsWith("tips_") && key !== "tips_btn") {
            el.innerHTML = t(key);
        } else {
            el.textContent = t(key);
        }
    });
    document.querySelectorAll("[data-i18n-placeholder]").forEach((el) => {
        const key = el.getAttribute("data-i18n-placeholder");
        el.placeholder = t(key);
    });
}

function updateLangToggle() {
    document.querySelectorAll(".lang-btn").forEach((btn) => {
        btn.classList.toggle("active", btn.dataset.lang === currentLang);
    });
}

function getVerdictLabels() {
    return {
        true: t("verdict_true"),
        mostly_true: t("verdict_mostly_true"),
        mixed: t("verdict_mixed"),
        mostly_false: t("verdict_mostly_false"),
        false: t("verdict_false"),
        unverifiable: t("verdict_unverifiable"),
    };
}

function getStrengthLabel(strength) {
    const map = { strong: t("strength_strong"), moderate: t("strength_moderate"), weak: t("strength_weak") };
    return map[strength] || "";
}
