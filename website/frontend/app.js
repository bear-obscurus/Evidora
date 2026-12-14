const form = document.getElementById("search-form");
const input = document.getElementById("claim-input");
const searchBtn = document.getElementById("search-btn");
const searchSection = document.getElementById("search-section");
const loading = document.getElementById("loading");
const results = document.getElementById("results");
const error = document.getElementById("error");

// Guard gegen Doppel-Submit (Audit #6): blockiert eine zweite Prüfung
// während eine läuft — verhindert parallele teure Requests und dass ein
// spät eintreffendes Stale-Result das UI überschreibt.
let isLoading = false;
// Der tatsächlich geprüfte Claim (Audit #5): NICHT input.value zum
// Render-/Share-Zeitpunkt lesen, sonst wird bei Weitertippen während des
// ~10-30 s-Streams das Verdict der falschen Behauptung zugeordnet.
let lastCheckedClaim = "";

// --- Authoritative-Pack-Marker (parallel to backend
// services/confidence_calibration.py AUTHORITATIVE_PACK_MARKERS)
// Substring-Match auf den Quellen-Namen — wenn ein Marker enthalten ist,
// gilt der Treffer als kuratierter Konsens-Pack-Hit (Frontend-Polish:
// dunkles-Blau-Badge statt generisches Grün).
const AUTHORITATIVE_PACK_MARKERS = [
    "Esoterik-Pack",
    "Geschichts-Pack",
    "Geschichte-Pack",
    "Verschwoerungen",
    "Tech-/KI-Faktencheck",
    "Gesundheits-Autoritäten",
    "Tier-/Natur-Mythen",
    "Ernährungs-Mythen",
    "Recht/Rechtsmythen",
    "Energie/Klima-Politik",
    "Migrations-Konsens",
    "Geographie",
    "Eurobarometer",
    "Finanzen-Mythen",
    "Bildungs-Mythen",
    "Internationale Quellen",
    "DESTATIS",
    "Sport-/Fitness-Mythen",
    "Kunst-/Kultur-Mythen",
    "Geschichts-Mythen-2",
    "Reproduktions-Medizin-Konsens",
    "Onkologie-Konsens",
    "Mental-Health-Konsens",
    "Substanzen-Konsens",
    "Digital-Familie-Konsens",
    "Geldanlage-Konsens",
    "Alltags-Mythen-Konsens",
    "Verkehrssicherheit-Konsens",
    "Tierhaltung-Konsens",
    "Cybersecurity-Konsens",
    "Lebensmittel-Sicherheit-Konsens",
    "Gleichstellung-Konsens",
    "Religionsgemeinschaften-Konsens",
    "Wirtschaftspolitik-Konsens",
    "Wohnen-Konsens",
];

function isAuthoritativePack(sourceName) {
    if (!sourceName) return false;
    const lc = sourceName.toLowerCase();
    return AUTHORITATIVE_PACK_MARKERS.some((m) => lc.includes(m.toLowerCase()));
}

// --- Character counter ---
const MAX_CLAIM = 500;
const charsRemainingEl = document.getElementById("chars-remaining");
const charCounterEl = document.getElementById("char-counter");

function updateCharCounter() {
    const remaining = MAX_CLAIM - input.value.length;
    charsRemainingEl.textContent = remaining;
    charCounterEl.classList.toggle("warn", remaining <= 50 && remaining > 0);
    charCounterEl.classList.toggle("limit", remaining <= 0);
}

input.addEventListener("input", updateCharCounter);
updateCharCounter();

// --- Tips toggle ---
const tipsBtn = document.getElementById("tips-btn");
const tipsPanel = document.getElementById("tips-panel");

tipsBtn.addEventListener("click", () => {
    const open = !tipsPanel.classList.contains("hidden");
    tipsPanel.classList.toggle("hidden");
    tipsBtn.setAttribute("aria-expanded", !open);
});

form.addEventListener("submit", async (e) => {
    e.preventDefault();
    if (isLoading) return;   // Doppel-Submit-Guard (Audit #6)
    const claim = input.value.trim();
    if (!claim) return;
    if (claim.length < 10 || claim.split(/\s+/).filter(Boolean).length < 2) {
        searchSection.className = "compact";
        showError(t("error_claim_too_short"));
        return;
    }
    if (claim.length > MAX_CLAIM) {
        searchSection.className = "compact";
        showError(t("error_claim_too_long"));
        return;
    }

    isLoading = true;
    if (searchBtn) searchBtn.disabled = true;
    showLoading();

    try {
        const response = await fetch("/api/check", {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                Accept: "text/event-stream",
            },
            body: JSON.stringify({ claim, lang: currentLang }),
        });

        if (!response.ok) {
            if (response.status === 429) {
                throw new Error(t("error_rate_limit"));
            }
            const err = await response.json().catch(() => ({}));
            throw new Error(err.detail || `${t("error_server")} (${response.status})`);
        }

        const reader = response.body.getReader();
        const decoder = new TextDecoder();
        let buffer = "";
        let streamDone = false;
        let gotResult = false;
        let eventType = null;

        // Timeout: abort if no result after 320s (matches backend Mistral
        // timeout of 300s + slack for source-collection + reranking)
        const timeout = setTimeout(() => {
            if (!gotResult) {
                reader.cancel();
                showError(currentLang === "de"
                    ? "Zeitüberschreitung — bitte erneut versuchen."
                    : "Request timed out — please try again.");
            }
        }, 320000);

        try {
            while (!streamDone) {
                const { done, value } = await reader.read();
                if (done) break;

                buffer += decoder.decode(value, { stream: true });
                const lines = buffer.split("\n");
                buffer = lines.pop();

                for (const line of lines) {
                    const trimmed = line.trim();
                    if (!trimmed || trimmed.startsWith(":")) continue; // skip empty lines and SSE comments/pings
                    if (trimmed.startsWith("event:")) {
                        eventType = trimmed.slice(6).trim();
                    } else if (trimmed.startsWith("data:") && eventType) {
                        let data;
                        try {
                            data = JSON.parse(trimmed.slice(5).trim());
                        } catch (parseErr) {
                            // Only swallow real JSON parse errors (SyntaxError).
                            // Errors we throw intentionally below must propagate.
                            console.error("SSE JSON parse error:", parseErr, "line:", trimmed.slice(0, 200));
                            eventType = null;
                            continue;
                        }
                        if (eventType === "step") {
                            setStep(data.step);
                        } else if (eventType === "synth_chunk") {
                            // Streamed token-progress while the synthesizer
                            // builds the verdict JSON. Show a live char-counter
                            // so the user sees the model is actively working
                            // (instead of staring at a frozen spinner during
                            // the ~10–15 s synthesis call).
                            updateSynthProgress(data.total_chars);
                        } else if (eventType === "error") {
                            if (data.detail === "MISTRAL_CREDITS_EXHAUSTED") {
                                throw new Error(t("error_credits_exhausted"));
                            }
                            throw new Error(data.detail);
                        } else if (eventType === "result") {
                            gotResult = true;
                            showResults(data, claim);
                        } else if (eventType === "done") {
                            streamDone = true;
                            reader.cancel();
                            break;
                        }
                        eventType = null;
                    }
                }
            }
        } finally {
            clearTimeout(timeout);
        }

        if (!gotResult && !streamDone) {
            throw new Error(currentLang === "de"
                ? "Verbindung unterbrochen — bitte erneut versuchen."
                : "Connection lost — please try again.");
        }
    } catch (err) {
        showError(err.message);
    } finally {
        isLoading = false;
        if (searchBtn) searchBtn.disabled = false;
    }
});

function showLoading() {
    searchSection.className = "compact";
    results.classList.add("hidden");
    error.classList.add("hidden");
    loading.classList.remove("hidden");
    setStep("analyze");
}

function setStep(step) {
    const steps = ["analyze", "search", "synthesize"];
    const textKeys = {
        analyze: "loading_analyze",
        search: "loading_search",
        synthesize: "loading_synthesize",
    };

    document.getElementById("loading-text").textContent = t(textKeys[step]);

    const currentIndex = steps.indexOf(step);
    steps.forEach((s, i) => {
        const el = document.getElementById(`step-${s}`);
        el.className = "step";
        if (i < currentIndex) el.classList.add("done");
        if (i === currentIndex) el.classList.add("active");
    });
}

// Live progress indicator during synthesizer streaming. Shows char-count
// of the response generated so far — turns the ~10–15 s wait from a
// frozen spinner into a visibly-active progress signal.
function updateSynthProgress(totalChars) {
    const text = document.getElementById("loading-text");
    if (!text) return;
    const base = t("loading_synthesize") || "Erstelle Bewertung...";
    text.textContent = `${base} (${totalChars} Zeichen)`;
}

function showResults(data, submittedClaim) {
    loading.classList.add("hidden");
    results.classList.remove("hidden");

    // Den TATSÄCHLICH geprüften Claim verwenden (Audit #5), nicht das
    // Eingabefeld — sonst wird bei Weitertippen während des Streams das
    // Verdict der falschen Behauptung zugeordnet (Anzeige + Verlauf +
    // Teilen-Link). Fallback auf input.value für Alt-Aufrufe.
    const claim = (submittedClaim !== undefined ? submittedClaim : input.value).trim();
    lastCheckedClaim = claim;
    const claimDisplay = document.getElementById("claim-display");
    if (claim) {
        claimDisplay.innerHTML = `<p class="claim-display-label">${t("claim_display_label")}</p><blockquote class="claim-display-text">${escapeHtml(claim)}</blockquote>`;
    } else {
        claimDisplay.innerHTML = "";
    }

    renderVerdict(data);
    renderEvidence(data.evidence || []);
    renderSources(data.raw_sources || []);
    renderDisclaimer(data.disclaimer);

    if (claim) saveToHistory(claim, sanitizeVerdict(data.verdict));
}

function showError(message) {
    loading.classList.add("hidden");
    results.classList.add("hidden");
    error.classList.remove("hidden");
    document.getElementById("error-text").textContent = message;
}

function resetSearch() {
    searchSection.className = "hero";
    results.classList.add("hidden");
    error.classList.add("hidden");
    loading.classList.add("hidden");
    input.value = "";
    input.focus();
}

function buildConfidenceTooltip(data) {
    const confidence = Math.round((data.confidence || 0) * 100);
    const coverage = data.source_coverage || {};
    const queried = coverage.queried || 0;
    const withResults = coverage.with_results || 0;
    const evidence = data.evidence || [];

    const strong = evidence.filter(e => e.strength === "strong").length;
    const moderate = evidence.filter(e => e.strength === "moderate").length;
    const weak = evidence.filter(e => e.strength === "weak").length;

    // Anzahl kuratierter Konsens-Pack-Treffer (Frontend-Polish):
    // signalisiert höhere methodische Sicherheit im Tooltip.
    const namesWithResults = coverage.names || [];
    const packHits = namesWithResults.filter((n) => isAuthoritativePack(n)).length;

    if (currentLang === "en") {
        if (withResults === 0) {
            return "No source returned relevant results — confidence 0% (unverifiable).";
        }
        const parts = [`${withResults} of ${queried} source${queried !== 1 ? "s" : ""} returned results.`];
        if (packHits > 0) parts.push(t("confidence_pack_boost").replace("{packs}", packHits));
        if (strong > 0) parts.push(`${strong} strong piece${strong > 1 ? "s" : ""} of evidence.`);
        if (moderate > 0) parts.push(`${moderate} moderate piece${moderate > 1 ? "s" : ""} of evidence.`);
        if (weak > 0) parts.push(`${weak} weak piece${weak > 1 ? "s" : ""} of evidence.`);
        if (confidence >= 80) parts.push("Clear evidence base → high confidence.");
        else if (confidence >= 50) parts.push("Partially supported evidence → moderate confidence.");
        else parts.push("Contradictory or incomplete evidence → low confidence.");
        return parts.join(" ");
    } else {
        if (withResults === 0) {
            return "Keine Quelle lieferte relevante Ergebnisse — Konfidenz 0% (nicht überprüfbar).";
        }
        const parts = [`${withResults} von ${queried} Quelle${queried !== 1 ? "n" : ""} lieferte${withResults !== 1 ? "n" : ""} Ergebnisse.`];
        if (packHits > 0) parts.push(t("confidence_pack_boost").replace("{packs}", packHits));
        if (strong > 0) parts.push(`${strong} ${strong > 1 ? "starke Belege" : "starker Beleg"}.`);
        if (moderate > 0) parts.push(`${moderate} ${moderate > 1 ? "mittlere Belege" : "mittlerer Beleg"}.`);
        if (weak > 0) parts.push(`${weak} ${weak > 1 ? "schwache Belege" : "schwacher Beleg"}.`);
        if (confidence >= 80) parts.push("Klare Datenlage → hohe Konfidenz.");
        else if (confidence >= 50) parts.push("Teilweise belegte Datenlage → mittlere Konfidenz.");
        else parts.push("Widersprüchliche oder unvollständige Evidenz → niedrige Konfidenz.");
        return parts.join(" ");
    }
}

// Verdict icon (Frontend-Polish B) — visual anchor for the verdict.
// Inline SVGs allow CSS to control color via currentColor.
function getVerdictIcon(verdict) {
    const icons = {
        true:
            '<svg class="verdict-icon icon-positive" viewBox="0 0 48 48" aria-hidden="true">' +
            '<circle cx="24" cy="24" r="22" fill="currentColor"/>' +
            '<path d="M14 24 L21 31 L34 17" fill="none" stroke="#fff" stroke-width="4" stroke-linecap="round" stroke-linejoin="round"/>' +
            '</svg>',
        mostly_true:
            '<svg class="verdict-icon icon-positive" viewBox="0 0 48 48" aria-hidden="true">' +
            '<circle cx="24" cy="24" r="22" fill="currentColor"/>' +
            '<path d="M14 24 L21 31 L34 17" fill="none" stroke="#fff" stroke-width="4" stroke-linecap="round" stroke-linejoin="round"/>' +
            '</svg>',
        mixed:
            '<svg class="verdict-icon icon-warning" viewBox="0 0 48 48" aria-hidden="true">' +
            '<path d="M24 4 L46 42 L2 42 Z" fill="currentColor"/>' +
            '<rect x="22" y="18" width="4" height="12" fill="#fff" rx="1"/>' +
            '<circle cx="24" cy="35" r="2" fill="#fff"/>' +
            '</svg>',
        mostly_false:
            '<svg class="verdict-icon icon-negative" viewBox="0 0 48 48" aria-hidden="true">' +
            '<circle cx="24" cy="24" r="22" fill="currentColor"/>' +
            '<path d="M16 16 L32 32 M32 16 L16 32" fill="none" stroke="#fff" stroke-width="4" stroke-linecap="round"/>' +
            '</svg>',
        false:
            '<svg class="verdict-icon icon-negative" viewBox="0 0 48 48" aria-hidden="true">' +
            '<circle cx="24" cy="24" r="22" fill="currentColor"/>' +
            '<path d="M16 16 L32 32 M32 16 L16 32" fill="none" stroke="#fff" stroke-width="4" stroke-linecap="round"/>' +
            '</svg>',
        unverifiable:
            '<svg class="verdict-icon icon-neutral" viewBox="0 0 48 48" aria-hidden="true">' +
            '<circle cx="24" cy="24" r="22" fill="currentColor"/>' +
            '<path d="M19 18 a6 6 0 1 1 6 8 v3" fill="none" stroke="#fff" stroke-width="3.5" stroke-linecap="round"/>' +
            '<circle cx="25" cy="34" r="2" fill="#fff"/>' +
            '</svg>',
    };
    return icons[verdict] || icons.unverifiable;
}

function renderVerdict(data) {
    const verdict = sanitizeVerdict(data.verdict);
    const labels = getVerdictLabels();
    const label = labels[verdict];
    const confidence = Math.round((data.confidence || 0) * 100);
    const coverage = data.source_coverage || {};
    const queried = coverage.queried || 0;
    const withResults = coverage.with_results || 0;
    const namesWithResults = new Set(coverage.names || []);
    const allNames = coverage.all_names || [];
    const sourceListHtml = allNames.map(n => {
        const has = namesWithResults.has(n);
        let cls, tooltip;
        if (!has) {
            cls = "source-miss";
            tooltip = t("source_miss_tooltip");
        } else if (isAuthoritativePack(n)) {
            cls = "source-hit-pack";
            tooltip = t("source_pack_tooltip");
        } else {
            cls = "source-hit-live";
            tooltip = t("source_live_tooltip");
        }
        return `<span class="source-tag ${cls}" title="${escapeHtml(tooltip)}">${escapeHtml(n)}</span>`;
    }).join(" ");

    let coverageWarning = "";
    if (queried > 0 && withResults === 0) {
        coverageWarning = `<div class="coverage-warning coverage-none">${t("source_coverage_none")}</div>`;
    } else if (withResults === 1) {
        coverageWarning = `<div class="coverage-warning coverage-low">${t("source_coverage_single")}</div>`;
    } else if (queried > 0 && withResults < 3) {
        // 0/1 sind schon oben abgedeckt — hier nur withResults === 2.
        // Absolute Schwelle statt Verhältnis: 3+ unabhängige Quellen
        // gelten als ausreichend, egal wie breit der Fan-Out war.
        // (Vorher: queried/3 — bei 107 Live-API + 40 Packs zu strikt.)
        coverageWarning = `<div class="coverage-warning coverage-low">${t("source_coverage_low")}</div>`;
    }

    const coverageDetail = queried > 0
        ? t("source_coverage_detail").replace("{with}", withResults).replace("{total}", queried)
        : "";

    document.getElementById("verdict-card").innerHTML = `
        <div class="verdict-${verdict}">
            <div class="verdict-header">
                ${getVerdictIcon(verdict)}
                <span class="verdict-badge badge-${verdict}">${label}</span>
            </div>
            <p class="verdict-summary">${renderInlineMarkdown(data.summary || "")}</p>
            ${data.nuance ? `<p class="verdict-nuance">${renderInlineMarkdown(data.nuance)}</p>` : ""}
            <div class="metrics-grid">
                <span class="metric-label">
                    <span class="tooltip-anchor" tabindex="0" role="button" aria-label="${buildConfidenceTooltip(data)}">
                        <svg class="info-icon" viewBox="0 0 16 16" width="13" height="13" aria-hidden="true"><circle cx="8" cy="8" r="7.5" stroke="currentColor" stroke-width="1" fill="none"/><text x="8" y="12" text-anchor="middle" font-size="10" fill="currentColor" font-family="serif" font-style="italic">i</text></svg>
                        <span class="tooltip-text">${escapeHtml(buildConfidenceTooltip(data))}</span>
                    </span>
                    ${t("confidence")}
                </span>
                <div class="confidence-track">
                    <div class="confidence-fill" style="width: 0%" data-target-width="${confidence}%"></div>
                </div>
                <span class="metric-value">${confidence}%</span>
                ${queried > 0 ? `
                <span class="metric-label">${t("source_coverage")}</span>
                <div class="coverage-track">
                    <div class="coverage-fill" style="width: 0%" data-target-width="${Math.round((withResults / queried) * 100)}%"></div>
                </div>
                <span class="metric-value">${coverageDetail}</span>` : ""}
            </div>
            ${queried > 0 ? `
            ${allNames.length ? `<div class="coverage-sources">${sourceListHtml}</div>` : ""}
            ${coverageWarning}` : ""}
        </div>
    `;

    const card = document.getElementById("verdict-card");
    card.className = `verdict-${verdict}`;

    // Animate confidence/coverage bars from 0 → target on next frame so
    // the CSS transition has something to animate from. Without this the
    // browser would just paint the final width and skip the transition.
    requestAnimationFrame(() => {
        card.querySelectorAll("[data-target-width]").forEach((el) => {
            el.style.width = el.dataset.targetWidth;
        });
    });
}

function renderEvidence(evidence) {
    const section = document.getElementById("evidence-section");
    if (!evidence.length) {
        section.innerHTML = "";
        return;
    }

    section.innerHTML = `
        <h2>${t("evidence_title")}</h2>
        ${evidence
            .map((e) => {
                const isPack = isAuthoritativePack(e.source || "");
                const packBadge = isPack
                    ? `<span class="source-pack-badge" title="${escapeHtml(t("source_pack_tooltip"))}">${escapeHtml(t("source_pack_label"))}</span>`
                    : "";
                return `
            <div class="evidence-card${isPack ? " evidence-card-pack" : ""}">
                <div class="evidence-header">
                    <span class="evidence-source">${escapeHtml(e.source || "")}${packBadge}</span>
                    <span class="evidence-strength strength-${e.strength || "weak"}">
                        ${getStrengthLabel(e.strength)}
                    </span>
                </div>
                <p class="evidence-finding">${renderInlineMarkdown(e.finding || "")}</p>
                ${e.url && sanitizeUrl(e.url) ? `<a class="evidence-link" href="${sanitizeUrl(e.url)}" target="_blank" rel="noopener">${escapeHtml(e.url)}</a>` : (e.url_tot ? `<span class="link-tot">${escapeHtml(t("link_tot"))}</span>` : "")}
            </div>
        `;
            })
            .join("")}
    `;
}

function renderSources(sources) {
    const section = document.getElementById("sources-section");
    if (!sources.length) {
        section.innerHTML = "";
        return;
    }

    const groups = sources.filter((s) => s.results && s.results.length > 0);
    if (!groups.length) {
        section.innerHTML = "";
        return;
    }

    section.innerHTML = `
        <h2>${t("sources_title")}</h2>
        ${groups
            .map(
                (group) => `
            <div class="source-group">
                <h3>${escapeHtml(group.source || "")}</h3>
                ${group.results
                    .map(
                        (r) => `
                    <div class="source-item">
                        ${r.url && sanitizeUrl(r.url) ? `<a class="source-title" href="${sanitizeUrl(r.url)}" target="_blank" rel="noopener">${escapeHtml(r.title || r.name || r.indicator_name || t("source_fallback"))}</a>` : `<span class="source-title">${escapeHtml(r.title || r.name || r.indicator_name || t("source_fallback"))}</span>`}
                        ${!r.url && r.url_tot ? `<span class="link-tot">${escapeHtml(t("link_tot"))}</span>` : ""}
                        ${r.display_value && r.display_value !== r.indicator_name ? `<p class="source-display-value">${escapeHtml(r.display_value)}</p>` : ""}
                        <div class="source-meta">
                            ${r.authors ? escapeHtml(r.authors) + " | " : ""}
                            ${r.journal ? escapeHtml(r.journal) + " | " : ""}
                            ${r.date ? escapeHtml(r.date) : ""}
                            ${r.status ? "Status: " + escapeHtml(r.status) : ""}
                            ${r.source ? escapeHtml(r.source) : ""}
                        </div>
                        ${r.description ? `<p class="source-description">${escapeHtml(r.description)}</p>` : ""}
                    </div>
                `
                    )
                    .join("")}
                ${group.attribution ? `<div class="source-attribution">${escapeHtml(group.attribution)}</div>` : ""}
            </div>
        `
            )
            .join("")}
    `;
}

function renderDisclaimer(text) {
    const section = document.getElementById("disclaimer-section");
    const raw = text || t("disclaimer_default");
    // Use the same inline-markdown rendering as summary/nuance so that
    // **bold** and *italic* produced by the synthesizer render consistently.
    // renderInlineMarkdown() calls escapeHtml() first → XSS-safe.
    section.innerHTML = renderInlineMarkdown(raw);
}

function escapeHtml(str) {
    const div = document.createElement("div");
    div.textContent = str;
    // textContent→innerHTML escaped & < >, aber NICHT " oder ' — die aber in
    // doppelt-gequoteten Attributen (title="…", href="…") ausbrechen könnten.
    // Attribut-sicher nachkodieren (in Text-Kontext rendern die Entities korrekt).
    return div.innerHTML.replace(/"/g, "&quot;").replace(/'/g, "&#39;");
}

function renderInlineMarkdown(str) {
    let safe = escapeHtml(str);
    // **bold** → <strong>bold</strong> (must come before single *)
    safe = safe.replace(/\*\*(.+?)\*\*/g, "<strong>$1</strong>");
    // *italic* → <em>italic</em>
    safe = safe.replace(/\*(.+?)\*/g, "<em>$1</em>");
    return safe;
}

function sanitizeUrl(url) {
    try {
        const parsed = new URL(url);
        if (["http:", "https:"].includes(parsed.protocol)) {
            return escapeHtml(parsed.href);
        }
    } catch {}
    return "";
}

const VALID_VERDICTS = ["true", "mostly_true", "mixed", "mostly_false", "false", "unverifiable"];

function sanitizeVerdict(verdict) {
    return VALID_VERDICTS.includes(verdict) ? verdict : "unverifiable";
}

// --- Search History ---
const HISTORY_KEY = "evidora_history";
const MAX_HISTORY = 10;

function getHistory() {
    try {
        return JSON.parse(localStorage.getItem(HISTORY_KEY) || "[]");
    } catch { return []; }
}

function saveToHistory(claim, verdict) {
    const history = getHistory().filter(h => h.claim !== claim);
    history.unshift({ claim, verdict, date: Date.now() });
    localStorage.setItem(HISTORY_KEY, JSON.stringify(history.slice(0, MAX_HISTORY)));
    renderHistory();
}

function clearHistory() {
    localStorage.removeItem(HISTORY_KEY);
    renderHistory();
}

function renderHistory() {
    const container = document.getElementById("search-history");
    const history = getHistory();

    if (!history.length) {
        container.classList.add("hidden");
        return;
    }

    container.classList.remove("hidden");
    container.innerHTML = `
        <div class="history-header">
            <span>${t("history_title")}</span>
            <button class="history-clear" onclick="clearHistory()">${t("history_clear")}</button>
        </div>
        ${history.map((h, i) => `
            <button type="button" class="history-item" onclick="useHistoryItem(${i})">
                <span class="history-verdict hv-${sanitizeVerdict(h.verdict)}">${getVerdictLabels()[h.verdict] || "?"}</span>
                <span class="history-claim">${escapeHtml(h.claim)}</span>
            </button>
        `).join("")}
    `;
}

function useHistoryItem(idx) {
    // Index-Lookup statt interpoliertem Claim-Text im onclick-Attribut
    // (kein User-Text mehr im inline-Handler → Attribut-XSS strukturell
    // ausgeschlossen; spiegelt useExampleClaim).
    const h = getHistory()[idx];
    if (!h) return;
    input.value = h.claim;
    document.getElementById("search-history").classList.add("hidden");
    form.dispatchEvent(new Event("submit", { bubbles: true, cancelable: true }));
}

// Show history on input focus or click (hero mode only)
// Note: Safari doesn't reliably fire "focus" on mouse click, so we listen to both
function maybeShowHistory() {
    if (searchSection.classList.contains("hero") && getHistory().length) {
        renderHistory();
    }
}
input.addEventListener("focus", maybeShowHistory);
input.addEventListener("click", maybeShowHistory);

// Hide history when clicking outside search area
document.addEventListener("click", (e) => {
    const historyEl = document.getElementById("search-history");
    if (!historyEl.contains(e.target) && !form.contains(e.target)) {
        historyEl.classList.add("hidden");
    }
});

// --- Toast notifications (Frontend-Polish C) ---
const TOAST_ICONS = {
    success: '<svg class="toast-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round"><polyline points="20 6 9 17 4 12"/></svg>',
    error: '<svg class="toast-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="10"/><line x1="15" y1="9" x2="9" y2="15"/><line x1="9" y1="9" x2="15" y2="15"/></svg>',
    info: '<svg class="toast-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="10"/><line x1="12" y1="16" x2="12" y2="12"/><line x1="12" y1="8" x2="12.01" y2="8"/></svg>',
};

function showToast(message, type = "info", durationMs = 3200) {
    const container = document.getElementById("toast-container");
    if (!container) return;
    const toast = document.createElement("div");
    toast.className = `toast toast-${type}`;
    toast.setAttribute("role", type === "error" ? "alert" : "status");
    toast.innerHTML = `${TOAST_ICONS[type] || TOAST_ICONS.info}<span class="toast-message">${escapeHtml(message)}</span>`;
    container.appendChild(toast);
    setTimeout(() => {
        toast.classList.add("toast-out");
        toast.addEventListener("animationend", () => toast.remove(), { once: true });
    }, durationMs);
}

// --- PDF Export ---
function exportPDF() {
    showToast(t("toast_pdf"), "info", 2000);
    // Give the toast a moment to render before the print dialog blocks the page
    setTimeout(() => window.print(), 150);
}

// --- Share ---
function copyToClipboard(text) {
    // Modern API (requires HTTPS)
    if (navigator.clipboard && navigator.clipboard.writeText) {
        return navigator.clipboard.writeText(text);
    }
    // Fallback for HTTP or older browsers
    return new Promise((resolve, reject) => {
        const textarea = document.createElement("textarea");
        textarea.value = text;
        textarea.style.position = "fixed";
        textarea.style.opacity = "0";
        document.body.appendChild(textarea);
        textarea.select();
        try {
            document.execCommand("copy") ? resolve() : reject();
        } catch (e) {
            reject(e);
        } finally {
            document.body.removeChild(textarea);
        }
    });
}

// Die Behauptung steht hinter "#", nicht hinter "?": Ein Fragment schickt
// der Browser nie an den Server, also landet sie in keinem Zugriffslog.
// Vorher (bis 4.11.2026) stand sie als ?claim= in der Anfrage — wer einen
// geteilten Link öffnete, stand mit Behauptung im nginx-Log.
function teilenLink(claim) {
    return `${window.location.origin}/#claim=${encodeURIComponent(claim)}`;
}

function shareResult() {
    // geprüften Claim teilen, nicht das evtl. weiterbearbeitete Feld (Audit #5)
    const claim = lastCheckedClaim || input.value.trim();
    const url = teilenLink(claim);

    copyToClipboard(url).then(() => {
        showToast(t("toast_link_copied"), "success");
    }).catch(() => {
        showToast(t("toast_link_failed"), "error");
    });
}

function reportResult() {
    const claim = lastCheckedClaim || input.value.trim();
    const verdictEl = document.querySelector(".verdict-badge");
    const verdict = verdictEl ? verdictEl.textContent.trim() : "?";
    const summaryEl = document.querySelector(".verdict-summary");
    const summary = summaryEl ? summaryEl.textContent.trim() : "";
    const url = teilenLink(claim);

    const subject = `[Evidora] ${t("report_subject")}: ${claim.substring(0, 80)}`;
    const body = `${t("report_claim")}: ${claim}\n${t("report_verdict")}: ${verdict}\n${t("report_summary")}: ${summary}\n\nURL: ${url}\n\n${t("report_reason")}:\n`;

    window.location.href = `mailto:Evidora@proton.me?subject=${encodeURIComponent(subject)}&body=${encodeURIComponent(body)}`;
    showToast(t("toast_mail_opened"), "info");
}

// --- Auto-fill from URL ---
function checkUrlParams() {
    // Neue Links tragen die Behauptung im Fragment, alte im Query-String —
    // beide funktionieren weiter.
    const ausFragment = new URLSearchParams(window.location.hash.replace(/^#/, ""));
    const claim = ausFragment.get("claim") || new URLSearchParams(window.location.search).get("claim");
    if (claim) {
        input.value = claim;
        form.dispatchEvent(new Event("submit", { bubbles: true, cancelable: true }));
    }
}

// Legal modals (Privacy, Imprint, Disclaimer)
let imprintData = null;

// A11Y: focus-trap state for modal — stores element to restore focus to on close.
let modalLastFocused = null;
let modalKeydownHandler = null;

// CSS selectors that count as "tabbable" for the focus trap.
const FOCUSABLE_SELECTOR = [
    "a[href]",
    "button:not([disabled])",
    "input:not([disabled])",
    "select:not([disabled])",
    "textarea:not([disabled])",
    "[tabindex]:not([tabindex='-1'])"
].join(",");

function getFocusableElements(container) {
    return Array.from(container.querySelectorAll(FOCUSABLE_SELECTOR))
        .filter(el => el.offsetWidth > 0 || el.offsetHeight > 0 || el.getClientRects().length > 0);
}

// Name, Ort und Kontakt des Betreibers kommen aus der Instanz-Konfiguration
// (/api/legal) — Impressum UND Datenschutzerklärung lesen dieselbe Quelle,
// damit der Verantwortliche nicht doppelt gepflegt wird.
async function ladeImpressum() {
    if (!imprintData) {
        try {
            const res = await fetch("/api/legal");
            imprintData = await res.json();
        } catch {
            imprintData = { configured: false };
        }
    }
    return imprintData;
}

async function openModal(type, e) {
    e.preventDefault();
    const body = document.getElementById("legal-body");

    if (type === "privacy") {
        const imp = await ladeImpressum();
        const verantwortlich = imp.configured
            ? `<strong>${escapeHtml(imp.name)}</strong>, ${escapeHtml(imp.location)}, E-Mail: ${escapeHtml(imp.email)}`
            : escapeHtml(t("privacy_controller_unconfigured"));
        body.innerHTML = t("privacy_html").replace(/\{verantwortlich\}/g, verantwortlich);
    } else if (type === "disclaimer") {
        body.innerHTML = t("disclaimer_page_html");
    } else if (type === "sources") {
        body.innerHTML = t("sources_html");
    } else if (type === "austria") {
        body.innerHTML = t("austria_html");
    } else if (type === "imprint") {
        await ladeImpressum();
        if (imprintData.configured) {
            body.innerHTML = t("imprint_html_configured")
                .replace(/\{name\}/g, escapeHtml(imprintData.name))
                .replace(/\{email\}/g, escapeHtml(imprintData.email))
                .replace(/\{location\}/g, escapeHtml(imprintData.location));
        } else {
            body.innerHTML = t("imprint_html_unconfigured");
        }
    }

    // Rechtstexte sind nur auf Deutsch verfügbar (rechtlich maßgebliche
    // Fassung, AT). Für FR/IT einen sichtbaren Hinweis voranstellen, statt
    // still auf Deutsch zurückzufallen (Audit #7).
    if (currentLang === "fr" || currentLang === "it") {
        body.innerHTML =
            `<p class="legal-lang-notice">${escapeHtml(t("legal_lang_notice"))}</p>`
            + body.innerHTML;
    }

    const modal = document.getElementById("legal-modal");
    modal.classList.remove("hidden");
    document.body.style.overflow = "hidden";

    // A11Y: store element to restore focus to (the trigger link/button)
    modalLastFocused = document.activeElement;

    // A11Y: hide background content from assistive tech
    document.querySelectorAll("main, footer, nav.lang-toggle").forEach(el => {
        el.setAttribute("inert", "");
        el.setAttribute("aria-hidden", "true");
    });

    // A11Y: move focus into the modal (close-button is the safe default)
    const closeBtn = modal.querySelector(".modal-close");
    if (closeBtn) closeBtn.focus();

    // A11Y: install Tab focus-trap (cycles between first/last focusable in modal)
    modalKeydownHandler = (ev) => {
        if (ev.key !== "Tab") return;
        const content = modal.querySelector(".modal-content");
        const focusable = getFocusableElements(content);
        if (focusable.length === 0) return;
        const first = focusable[0];
        const last = focusable[focusable.length - 1];
        if (ev.shiftKey && document.activeElement === first) {
            ev.preventDefault();
            last.focus();
        } else if (!ev.shiftKey && document.activeElement === last) {
            ev.preventDefault();
            first.focus();
        }
    };
    modal.addEventListener("keydown", modalKeydownHandler);
}

function closeModal(e) {
    if (e) e.preventDefault();
    const modal = document.getElementById("legal-modal");
    modal.classList.add("hidden");
    document.body.style.overflow = "";

    // A11Y: remove keydown trap
    if (modalKeydownHandler) {
        modal.removeEventListener("keydown", modalKeydownHandler);
        modalKeydownHandler = null;
    }

    // A11Y: re-expose background content to assistive tech
    document.querySelectorAll("main, footer, nav.lang-toggle").forEach(el => {
        el.removeAttribute("inert");
        el.removeAttribute("aria-hidden");
    });

    // A11Y: restore focus to the element that opened the modal
    if (modalLastFocused && typeof modalLastFocused.focus === "function") {
        modalLastFocused.focus();
        modalLastFocused = null;
    }
}

document.addEventListener("keydown", (e) => {
    if (e.key === "Escape") {
        const modal = document.getElementById("legal-modal");
        if (!modal.classList.contains("hidden")) {
            closeModal(e);
        }
    }
});

// --- Example Claims (clickable suggestions on the home page) ---
// How many examples to show per page-load (random subset of the pool).
const EXAMPLE_CLAIMS_VISIBLE = 8;

// Cache of the currently-rendered subset. useExampleClaim(idx) looks up by
// position in this list — NOT by position in the i18n pool, because we pick
// a random subset per page-load.
let renderedExamples = [];

function pickRandomExamples(pool, n) {
    // Fisher-Yates shuffle, then slice. Original pool stays untouched.
    const arr = pool.slice();
    for (let i = arr.length - 1; i > 0; i--) {
        const j = Math.floor(Math.random() * (i + 1));
        [arr[i], arr[j]] = [arr[j], arr[i]];
    }
    return arr.slice(0, Math.min(n, arr.length));
}

function renderExampleClaims() {
    const container = document.getElementById("example-claims");
    if (!container) return;
    const pool = (TRANSLATIONS[currentLang] && TRANSLATIONS[currentLang].example_claims) || [];
    renderedExamples = pickRandomExamples(pool, EXAMPLE_CLAIMS_VISIBLE);
    container.innerHTML = renderedExamples.map((ex, i) => `
        <button type="button" class="example-claim-btn"
                onclick="useExampleClaim(${i})"
                data-i18n-tooltip="example_tooltip">
            <span class="example-icon" aria-hidden="true">${ex.icon || "•"}</span>
            <span class="example-text">${escapeHtml(ex.text)}</span>
        </button>
    `).join("");
}

function useExampleClaim(idx) {
    const ex = renderedExamples[idx];
    if (!ex) return;
    input.value = ex.text;
    updateCharCounter();
    // Hide history if showing
    const historyEl = document.getElementById("search-history");
    if (historyEl) historyEl.classList.add("hidden");
    // Submit immediately
    form.dispatchEvent(new Event("submit", { bubbles: true, cancelable: true }));
}

// Apply saved language on load, check URL params
document.addEventListener("DOMContentLoaded", () => {
    setLanguage(currentLang);
    renderExampleClaims();
    checkUrlParams();
});
