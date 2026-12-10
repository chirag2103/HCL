from html import escape


def table(headers, rows):
    heading = "".join(f"<th scope='col'>{escape(str(value))}</th>" for value in headers)
    body = "".join(
        "<tr>" + "".join(f"<td>{escape(str(value))}</td>" for value in row) + "</tr>"
        for row in rows
    )
    return f"<table><thead><tr>{heading}</tr></thead><tbody>{body}</tbody></table>"


def activity_steps(queries):
    order = ("staging", "quarantine", "duplicate_audit", "silver", "backfill", "fact", "kpi")
    return sorted(queries, key=lambda name: order.index(name.partition(":")[0]))


class LiveBoard:
    def __init__(self, path, identifier, titles, workflow):
        self.path = path
        self.identifier = identifier
        self.workflow = workflow
        self.runs = [
            {"title": title, "id": f"{identifier}-{suffix}", "status": "Waiting", "phase": ""}
            for title, suffix in titles
        ]
        self.results = {}
        self.message = "Preparing the demo files"
        self.finished = False
        self.error = False
        self.save()

    def update(self, batch, state, phase="", *, queries=None, counts=None):
        run = self.runs[batch]
        if (state, phase) != (run["status"], run["phase"]):
            print(f'{run["title"]} - {state}' + (f" ({phase})" if phase else ""), flush=True)
        run.update(status=state, phase=phase)
        if queries is not None:
            run["queries"] = queries
        if counts is not None:
            run["counts"] = counts
        self.save()

    def console_url(self, identifier):
        region = self.workflow.split(":")[3]
        arn = self.workflow.replace(":stateMachine:", ":execution:") + f":{identifier}-a1"
        return f"https://{region}.console.aws.amazon.com/states/home?region={region}#/executions/details/{arn}"

    def save(self):
        runs = []
        for run in self.runs:
            stage = run.get("phase") or "—"
            link = escape(self.console_url(run["id"]), quote=True)
            execution = ""
            if run["status"] not in {"Waiting", "Uploading to S3", "Waiting For Event"}:
                execution = f'<p><a href="{link}" target="_blank" rel="noopener">Open Step Functions execution</a></p>'
            details = ""
            if run.get("counts"):
                counts = run["counts"]
                details += (
                    f'<p class="muted">{counts["rows"]} input rows · '
                    f'{counts["accepted"]} accepted · {counts["quarantined"]} quarantined</p>'
                )
            if queries := run.get("queries"):
                open_state = " open" if run["status"] == "Running" else ""
                details += f"<details{open_state}><summary>Athena steps</summary>" + table(
                    ("Step", "Status"),
                    ((step, queries[step]["state"]) for step in activity_steps(queries)),
                ) + "</details>"
            runs.append(
                f'<section><h2>{escape(run["title"])}</h2><p class="status">'
                f'{escape(run["status"])}</p><p>Current step: <code>{escape(stage)}</code></p>'
                f"{execution}{details}</section>"
            )
        result_tables = "".join(
            f'<section><h2>{escape(self.runs[index]["title"])} results</h2>'
            + table(("Order", "Reconciliation", "Expected (BRL)", "Paid (BRL)"), (
                (row["order_id"].removeprefix(self.identifier + "-"), row["reconciliation_status"],
                 row["expected_total"], row["paid_total"])
                for row in rows if row["order_id"].removeprefix(self.identifier + "-") in {"late-a", "late-b"}
            ))
            + "</section>"
            for index, rows in self.results.items()
        )
        refresh = '' if self.finished else '<meta http-equiv="refresh" content="4">'
        tone = "error" if self.error else "muted"
        output = f"""<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
{refresh}
<title>ChronosLedger Live Demo</title>
<style>
body {{margin:0;background:#f3f6f7;color:#172937;font:15px/1.5 system-ui,sans-serif}}
main {{max-width:1100px;padding:24px;margin:auto}} h1,h2,p {{margin:0 0 7px}}
header {{border-bottom:2px solid #087366;margin-bottom:16px;padding-bottom:12px}}
.grid {{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,260px),1fr));gap:14px;margin-bottom:14px}}
section {{background:#fff;border:1px solid #dce5e8;border-radius:10px;padding:16px}}
.muted {{color:#526774}} .error {{color:#9d251e}} .status {{color:#086c65;font-weight:700}}
table {{border-collapse:collapse;width:100%;font-variant-numeric:tabular-nums}}
th,td {{padding:6px;text-align:left;border-bottom:1px solid #e6eeef;overflow-wrap:anywhere}}
a {{color:#075b53}} h2 {{font-size:18px}}
</style>
<main><header><h1>ChronosLedger Live Demo</h1><p class="{tone}">{escape(self.message)}</p>
<p class="muted">Run <code>{escape(self.identifier)}</code> · Fixture orders only</p></header>
<div class="grid">{result_tables}</div><div class="grid">{"".join(runs)}</div></main>
</html>
"""
        temporary = self.path.with_suffix(".tmp")
        temporary.write_text(output, encoding="utf-8")
        temporary.replace(self.path)
