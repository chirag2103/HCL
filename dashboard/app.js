"use strict";

const byId = id => document.getElementById(id);
const count = new Intl.NumberFormat("en-US");
const signed = new Intl.NumberFormat("en-US", {signDisplay: "exceptZero"});
const currency = new Intl.NumberFormat("pt-BR", {style: "currency", currency: "BRL"});
const percent = n => n == null ? "—" : Number(n).toFixed(2) + "%";
const period = row => row.purchase_year + "-" + String(row.purchase_month).padStart(2, "0");
let snapshot;

function element(tag, text) {
    const node = document.createElement(tag);
    node.textContent = text;
    return node;
}

function rows(target, values) {
    byId(target).replaceChildren(...values.map(values => {
        const row = document.createElement("tr");
        row.append(...values.map((value, index) => {
            const cell = element(index ? "td" : "th", value);
            if (!index) cell.scope = "row";
            return cell;
        }));
        return row;
    }));
}

function bars(id, values, format) {
    const max = Math.max(1, ...values.map(([, value]) => Number(value)));
    byId(id).replaceChildren(...values.map(([label, value]) => {
        const group = document.createElement("div");
        const heading = document.createElement("div");
        heading.className = "bar-label";
        heading.append(element("span", label), element("strong", format.format(value)));
        const meter = document.createElement("meter");
        meter.max = max;
        meter.value = value;
        meter.setAttribute("aria-label", label);
        group.append(heading, meter);
        return group;
    }));
}

function options(id, values, preferred) {
    const select = byId(id);
    const current = select.options.length ? select.value : preferred;
    select.replaceChildren(...values.map(([value, label]) => new Option(label, value)));
    if (values.some(([value]) => value === current)) select.value = current;
}

function renderExplorer() {
    if (!snapshot) return;
    const month = byId("month").value;
    const state = byId("state").value;
    const selected = snapshot.data.monthly.filter(row => period(row) === month && (!state || state === row.customer_state));
    selected.sort((a, b) => Number(b.total_orders) - Number(a.total_orders));
    rows("monthly", selected.map(row => [row.customer_state, count.format(row.total_orders),
        currency.format(row.gmv), currency.format(row.paid_total), count.format(row.unique_customers),
        percent(row.mismatch_rate_pct), percent(row.late_delivery_rate_pct)]));
    byId("filter-count").textContent = selected.length ? count.format(selected.length) + " state rows" : "No data for this selection";
}

function renderTrend() {
    const months = new Map();
    for (const row of snapshot.data.monthly) {
        if (String(row.purchase_year) !== byId("year").value) continue;
        const month = period(row);
        months.set(month, (months.get(month) || 0) + Number(row.total_orders));
    }
    bars("trend", [...months.entries()].sort(), count);
}

function render(data, verification) {
    snapshot = data;
    const totals = data.data.totals[0];
    byId("totals").replaceChildren(...[
        ["Orders", count.format(totals.orders)],
        ["Gross merchandise value", currency.format(totals.gmv)],
        ["Order payments", currency.format(totals.paid_total)]
    ].map(([label, value]) => {
        const card = document.createElement("div");
        card.append(element("dt", label), element("dd", value));
        return card;
    }));
    const statusMap = entries => new Map(entries.map(row => [row.reconciliation_status, Number(row.records)]));
    const baseline = statusMap(data.baseline || []);
    const latest = statusMap(data.data.statuses);
    rows("statuses", [
        ["MATCHED", "Matched"], ["UNPAID_PENDING", "Unpaid / pending"],
        ["AMOUNT_MISMATCH", "Amount mismatch"], ["ORPHAN_PAYMENT", "Orphan payment"]
    ].map(([key, label]) => {
        const after = latest.get(key) ?? 0;
        const before = baseline.get(key) ?? 0;
        return [label, data.baseline ? count.format(before) : "—", count.format(after),
            data.baseline ? signed.format(after - before) : "—"];
    }));
    byId("recon-caption").textContent = "Cumulative warehouse totals after processing";
    bars("payments", data.data.payments.map(row => [
        row.payment_type.replaceAll("_", " "), row.total_payment_value
    ]).sort((a, b) => Number(b[1]) - Number(a[1])), currency);
    byId("quality").replaceChildren(...(data.data.quarantine.length ? data.data.quarantine.map(row =>
        element("p", count.format(row.records) + " · " + row.error_reason)
    ) : [element("p", "No rejected rows in this upload")]));
    const evidence = verification?.run_id === data.run_id ? verification : null;
    const checks = evidence ? [
        element("p", evidence.replay_verified ? "Batch 2 replay verified" : "Replay evidence unavailable"),
        element("p", evidence.dlq_verified ? "Malformed-file routing verified" : "DLQ evidence unavailable"),
        element("p", percent(evidence.reduction_pct) + " fewer Athena bytes scanned for " + evidence.period)
    ] : [element("p", "Replay and pruning evidence pending for this run")];
    if (evidence?.recovery_verified) checks.push(element("p", "Warehouse recovery verified after interruption"));
    byId("verification").replaceChildren(...checks);
    const hasScanSizes = Number.isFinite(evidence?.all_months_bytes) && Number.isFinite(evidence?.single_month_bytes);
    const bytes = new Intl.NumberFormat("en-US", {style: "unit", unit: "byte", unitDisplay: "long"});
    bars("pruning", hasScanSizes ? [
        ["All purchase months", evidence.all_months_bytes],
        [evidence.period, evidence.single_month_bytes]
    ] : [], bytes);
    const months = [...new Set(data.data.monthly.map(period))].sort().reverse();
    const states = [...new Set(data.data.monthly.map(row => row.customer_state))].sort();
    const years = [...new Set(months.map(month => month.slice(0, 4)))];
    options("month", months.map(value => [value, value]), "2018-01");
    options("state", [["", "All states"], ...states.map(value => [value, value])], "");
    options("year", years.map(value => [value, value]), "2018");
    renderExplorer();
    renderTrend();
    byId("content").hidden = false;
}

async function refresh() {
    try {
        const [latest, verification] = await Promise.all([
            fetch("latest.json", {cache: "no-store"}),
            fetch("verification.json", {cache: "no-store"}).catch(() => null)
        ]);
        if (!latest.ok) throw new Error("Snapshot unavailable");
        const data = await latest.json();
        if (data.schema_version !== 1) throw new Error("Unsupported snapshot");
        render(data, verification?.ok ? await verification.json().catch(() => null) : null);
        byId("freshness").textContent = "Batch " + data.batch + " · " + data.run_id + " · " +
            new Date(data.completed_ms).toLocaleString();
    } catch {
        byId("freshness").textContent = snapshot
            ? "Refresh unavailable · showing " + snapshot.run_id
            : "Waiting for the first published run";
    }
}

byId("year").addEventListener("change", renderTrend);
byId("month").addEventListener("change", renderExplorer);
byId("state").addEventListener("change", renderExplorer);
refresh();
setInterval(refresh, 30000);

