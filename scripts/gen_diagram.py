# Regenerates docs/images/how-it-works-{light,dark}.svg:
#   python scripts/gen_diagram.py docs/images
import sys

THEMES = {
    "light": dict(
        bg="#ffffff",
        panel="#f6f8fa",
        border="#d0d7de",
        box="#ffffff",
        text="#1f2328",
        muted="#59636e",
        live="#0969da",
        repair="#bf8700",
        sf="#0b5cab",
        sync="#1a7f37",
        db="#8250df",
    ),
    "dark": dict(
        bg="#0d1117",
        panel="#161b22",
        border="#30363d",
        box="#0d1117",
        text="#e6edf3",
        muted="#9198a1",
        live="#4493f8",
        repair="#d29922",
        sf="#58a6ff",
        sync="#3fb950",
        db="#a371f7",
    ),
}


def svg(t):
    o = []
    a = o.append
    W, H = 1000, 470
    a(
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" viewBox="0 0 {W} {H}" '
        'font-family="-apple-system,BlinkMacSystemFont,Segoe UI,Helvetica,Arial,sans-serif">'
    )
    marker = (
        '<marker id="{id}" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="8" markerHeight="8" '
        'orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" fill="{fill}"/></marker>'
    )
    a("<defs>" + marker.format(id="al", fill=t["live"]) + marker.format(id="ar", fill=t["repair"]) + "</defs>")
    a(f'<rect width="{W}" height="{H}" rx="12" fill="{t["bg"]}"/>')

    def panel(x, w, title, sub, col):
        a(f'<rect x="{x}" y="20" width="{w}" height="380" rx="10" fill="{t["panel"]}" stroke="{t["border"]}"/>')
        a(f'<rect x="{x}" y="20" width="{w}" height="5" rx="2" fill="{col}"/>')
        a(f'<text x="{x + w / 2}" y="52" text-anchor="middle" font-size="17" font-weight="600" fill="{t["text"]}">{title}</text>')
        a(f'<text x="{x + w / 2}" y="71" text-anchor="middle" font-size="12" fill="{t["muted"]}">{sub}</text>')

    def box(x, y, w, h, lines, col=None, dash=False):
        st = col or t["border"]
        d = ' stroke-dasharray="6 4"' if dash else ""
        a(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="8" fill="{t["box"]}" stroke="{st}" stroke-width="1.5"{d}/>')
        n = len(lines)
        cy = y + h / 2 - (n - 1) * 9
        for i, line in enumerate(lines):
            bold = i == 0
            size, weight = (14, 600) if bold else (12, 400)
            fill = t["text"] if bold else t["muted"]
            a(
                f'<text x="{x + w / 2}" y="{cy + i * 18 + 5}" text-anchor="middle" '
                f'font-size="{size}" font-weight="{weight}" fill="{fill}">{line}</text>'
            )

    def arrow(pts, kind, both=False):
        col = t["live"] if kind == "l" else t["repair"]
        d = ' stroke-dasharray="7 5"' if kind == "r" else ""
        s = f' marker-start="url(#a{kind})"' if both else ""
        p = " ".join(f"{x},{y}" for x, y in pts)
        a(f'<polyline points="{p}" fill="none" stroke="{col}" stroke-width="2.2"{d}{s} marker-end="url(#a{kind})"/>')

    def label(x, y, txt, col, anchor="middle"):
        a(f'<text x="{x}" y="{y}" text-anchor="{anchor}" font-size="11.5" font-weight="500" fill="{col}">{txt}</text>')

    panel(20, 240, "Salesforce", "your org", t["sf"])
    panel(310, 380, "sfsync", "one Python process", t["sync"])
    panel(740, 240, "Your database", "PostgreSQL (pluggable sink)", t["db"])

    # Salesforce
    box(40, 90, 200, 50, ["Record change", "create · update · delete · undelete"])
    box(40, 170, 200, 60, ["Change Data Capture", "event bus, kept 72 h"], t["live"])
    box(40, 280, 200, 46, ["REST API", "describe · query · retrieve"], t["repair"])
    box(40, 338, 200, 46, ["Bulk API 2.0", "large re-reads and loads"], t["repair"])
    arrow([(140, 140), (140, 168)], "l")

    # sfsync live
    box(330, 170, 160, 60, ["Pub/Sub API", "gRPC stream per topic"], t["live"])
    box(510, 170, 160, 60, ["Decode + map", "Avro → upserts/deletes"], t["live"])
    arrow([(240, 200), (328, 200)], "l")
    label(284, 192, "push", t["live"])
    arrow([(490, 200), (508, 200)], "l")
    # repairer
    box(
        330,
        290,
        340,
        90,
        ["Re-reads and repairs", "gap and overflow events · outages over 72 h", "nightly reconcile · bootstrap · unseen rows"],
        t["repair"],
        dash=True,
    )
    arrow([(328, 303), (242, 303)], "r", both=True)
    arrow([(328, 361), (242, 361)], "r", both=True)
    label(285, 295, "re-read", t["repair"])
    label(285, 353, "re-read", t["repair"])
    arrow([(590, 230), (590, 288)], "r")
    label(597, 263, "hand off", t["repair"], "start")

    # DB
    a(f'<rect x="752" y="150" width="216" height="138" rx="9" fill="none" stroke="{t["live"]}" stroke-width="1.2" stroke-dasharray="3 3"/>')
    label(860, 166, "one transaction per batch", t["live"])
    box(765, 175, 190, 48, ["Table per object", "columns from describe"])
    box(765, 232, 190, 46, ["Checkpoint", "replay Id per topic"])
    arrow([(670, 200), (763, 200)], "l")
    label(716, 192, "apply", t["live"])
    arrow([(670, 335), (860, 335), (860, 290)], "r")
    label(765, 327, "repaired rows", t["repair"])

    # legend
    y = 432
    a(f'<line x1="250" y1="{y}" x2="290" y2="{y}" stroke="{t["live"]}" stroke-width="2.2" marker-end="url(#al)"/>')
    a(f'<text x="300" y="{y + 4}" font-size="12.5" fill="{t["text"]}">Live path: changes land within seconds</text>')
    a(f'<line x1="560" y1="{y}" x2="600" y2="{y}" stroke="{t["repair"]}" stroke-width="2.2" stroke-dasharray="7 5" marker-end="url(#ar)"/>')
    a(f'<text x="610" y="{y + 4}" font-size="12.5" fill="{t["text"]}">Repair path: re-reads when events can’t</text>')
    a("</svg>")
    return "\n".join(o)


out = sys.argv[1]
for k, v in THEMES.items():
    open(f"{out}/how-it-works-{k}.svg", "w").write(svg(v))
