"""Builds the NexoMart ER diagram and its relationship table from one definition.

Source of truth: the TABLES and RELATIONS below, read from dbapi/api/models (checked 2026-12-13).
Outputs:
  docs/assets/er_model.png / er_model.svg   crow's-foot diagram (needs Graphviz `neato`; layout is placed by hand, see CELLS)
  docs/01-modelagem-dados/ER_MODEL.md       the table between the er:begin / er:end markers is rewritten

Run:  python3 docs/assets/er_diagram.py
Update this file when a model gains or loses a foreign key, then re-run.
"""

import subprocess
from pathlib import Path

ASSETS = Path(__file__).resolve().parent
DOC = ASSETS.parent / "01-modelagem-dados" / "ER_MODEL.md"

# schema -> (fill colour, header colour)
SCHEMAS = {
    "person": ("#EAF2FB", "#9CC3EA"),
    "humanresources": ("#F3ECF9", "#C9B0E3"),
    "product": ("#EAF6EC", "#9FD3A8"),
    "sales": ("#FDF1E3", "#F2C48F"),
    "warehouse": ("#EEF1F4", "#B5C0CC"),
    "purchasing": ("#FBEDED", "#E3A6A6"),
    "marketing": ("#FFF9DD", "#E8D77A"),
}

# schema.table -> (partition note or "", [(kind, column)]) ; kind: PK, FK (DB constraint), LK (logical, no constraint)
TABLES = {
    "person.countryregion": ("", [("PK", "country_id")]),
    "person.stateprovince": ("", [("PK", "state_province_id"), ("FK", "country_id")]),
    "person.customer": (
        "partition: country_id",
        [("PK", "customer_id"), ("PK", "country_id"), ("FK", "state_province_id")],
    ),
    "person.customer_email": ("", [("PK", "customer_email_id"), ("LK", "customer_id")]),
    "person.seller": ("", [("PK", "seller_id"), ("FK", "country_id")]),
    "humanresources.department": (
        "",
        [("PK", "department_id"), ("FK", "parent_department_id"), ("FK", "manager_id")],
    ),
    "humanresources.jobrole": ("", [("PK", "jobrole_id")]),
    "humanresources.employee": (
        "",
        [
            ("PK", "employee_id"),
            ("FK", "jobrole_id"),
            ("FK", "department_id"),
            ("FK", "manager_id"),
            ("FK", "country_id"),
            ("FK", "state_province_id"),
        ],
    ),
    "product.productmodel": ("", [("PK", "productmodel_id")]),
    "product.productcategory": ("", [("PK", "category_id"), ("FK", "parent_category_id")]),
    "product.product": ("", [("PK", "product_id"), ("FK", "model_id"), ("FK", "category_id")]),
    "product.productembedding": ("", [("PK", "embedding_id"), ("LK", "product_id (unique)")]),
    "sales.saleschannel": ("", [("PK", "saleschannel_id")]),
    "sales.specialoffer": ("", [("PK", "special_offer_id")]),
    "sales.specialofferproduct": (
        "",
        [("PK", "specialoffer_product_id"), ("FK", "special_offer_id"), ("FK", "product_id")],
    ),
    "sales.salesorder": (
        "partition: order_date",
        [
            ("PK", "salesorder_id"),
            ("PK", "order_date"),
            ("LK", "customer_id"),
            ("FK", "saleschannel_id"),
            ("FK", "specialoffer_id"),
            ("FK", "store_id"),
        ],
    ),
    "sales.ordereventlog": ("", [("PK", "event_id"), ("LK", "salesorder_id")]),
    "sales.returnorder": (
        "",
        [
            ("PK", "return_id"),
            ("LK", "salesordernumber"),
            ("LK", "customer_id"),
            ("FK", "store_id"),
            ("FK", "product_id"),
        ],
    ),
    "warehouse.warehouselocation": ("", [("PK", "warehouselocation_id")]),
    "warehouse.transactiontype": ("", [("PK", "transactiontype_id")]),
    "warehouse.productinventory": (
        "",
        [("PK", "inventory_id"), ("FK", "product_id"), ("FK", "warehouselocation_id")],
    ),
    "warehouse.transactionhistory": (
        "partition: transaction_date",
        [
            ("PK", "transaction_id"),
            ("PK", "transaction_date"),
            ("LK", "reference_order_id"),
            ("FK", "product_id"),
            ("FK", "transactiontype_id"),
        ],
    ),
    "purchasing.vendor": ("", [("PK", "vendor_id")]),
    "purchasing.purchaseorderheader": (
        "partition: order_date",
        [("PK", "purchaseorderheader_id"), ("PK", "order_date"), ("FK", "vendor_id"), ("FK", "employee_id")],
    ),
    "purchasing.purchaseorderdetail": (
        "partition: created_at",
        [("PK", "purchaseorderdetail_id"), ("PK", "created_at"), ("LK", "purchaseorderheader_id"), ("FK", "product_id")],
    ),
    "purchasing.purchaseorderaudit": (
        "partition: created_at",
        [("PK", "audit_id"), ("PK", "created_at"), ("LK", "purchaseorderheader_id"), ("FK", "employee_id")],
    ),
    "marketing.channel": ("", [("PK", "channel_id")]),
    "marketing.marketingcampaign": ("", [("PK", "campaign_id"), ("FK", "channel_id")]),
    "marketing.marketingadgroup": ("", [("PK", "ad_group_id"), ("FK", "campaign_id")]),
    "marketing.advertise": ("", [("PK", "ad_id"), ("FK", "ad_group_id")]),
    "marketing.dailyperformance": (
        "partition: date_ref",
        [
            ("PK", "performance_id"),
            ("PK", "date_ref"),
            ("FK", "campaign_id"),
            ("FK", "ad_group_id"),
            ("FK", "ad_id"),
        ],
    ),
}

# (parent, child, child column, parent side, child side, enforcement, note)
# parent side: "1" exactly one, "0..1" optional parent. child side: "0..N", "1..N", "0..1".
# enforcement: "fk" DB constraint, "logical" seeder-enforced only, "json" inside a JSONB column.
R = [
    # person
    ("person.countryregion", "person.stateprovince", "country_id", "1", "0..N", "fk", ""),
    ("person.countryregion", "person.customer", "country_id", "1", "0..N", "fk", "also the partition key and part of the PK"),
    ("person.stateprovince", "person.customer", "state_province_id", "1", "0..N", "fk", ""),
    ("person.countryregion", "person.seller", "country_id", "1", "0..N", "fk", ""),
    ("person.customer", "person.customer_email", "customer_id", "1", "1..N", "logical", "a customer can register several emails; each one is a row, so past emails stay as history"),
    # humanresources
    ("humanresources.department", "humanresources.department", "parent_department_id", "0..1", "0..N", "fk", "department tree; top level has no parent"),
    ("humanresources.department", "humanresources.employee", "department_id", "1", "0..N", "fk", ""),
    ("humanresources.jobrole", "humanresources.employee", "jobrole_id", "1", "0..N", "fk", ""),
    ("humanresources.employee", "humanresources.employee", "manager_id", "0..1", "0..N", "fk", "org pyramid; the CEO has no manager"),
    ("humanresources.employee", "humanresources.department", "manager_id", "0..1", "0..N", "fk", "who heads the department"),
    ("person.countryregion", "humanresources.employee", "country_id", "1", "0..N", "fk", ""),
    ("person.stateprovince", "humanresources.employee", "state_province_id", "0..1", "0..N", "fk", "null when the country has no states loaded"),
    # product
    ("product.productmodel", "product.product", "model_id", "1", "0..N", "fk", ""),
    ("product.productcategory", "product.product", "category_id", "1", "0..N", "fk", ""),
    ("product.productcategory", "product.productcategory", "parent_category_id", "0..1", "0..N", "fk", "category tree"),
    ("product.product", "product.productembedding", "product_id", "1", "0..1", "logical", "unique column; FK left out on purpose"),
    # sales
    ("sales.saleschannel", "sales.salesorder", "saleschannel_id", "1", "0..N", "fk", ""),
    ("sales.specialoffer", "sales.salesorder", "specialoffer_id", "1", "0..N", "fk", ""),
    ("person.seller", "sales.salesorder", "store_id", "1", "0..N", "fk", "the selling store is a seller"),
    ("person.customer", "sales.salesorder", "customer_id", "1", "0..N", "logical", "customer and salesorder are both partitioned"),
    ("sales.specialoffer", "sales.specialofferproduct", "special_offer_id", "1", "0..N", "fk", "bridge: offers to products"),
    ("product.product", "sales.specialofferproduct", "product_id", "1", "0..N", "fk", "bridge: offers to products"),
    ("sales.salesorder", "sales.ordereventlog", "salesorder_id", "1", "1..N", "logical", "about 4.8 events per order"),
    ("sales.salesorder", "sales.returnorder", "salesordernumber", "1", "0..N", "logical", "joins on the order number (SO-...), not the id"),
    ("person.customer", "sales.returnorder", "customer_id", "1", "0..N", "logical", ""),
    ("person.seller", "sales.returnorder", "store_id", "1", "0..N", "fk", ""),
    ("product.product", "sales.returnorder", "product_id", "1", "0..N", "fk", ""),
    # warehouse
    ("warehouse.warehouselocation", "warehouse.productinventory", "warehouselocation_id", "1", "0..N", "fk", ""),
    ("product.product", "warehouse.productinventory", "product_id", "1", "0..N", "fk", ""),
    ("warehouse.transactiontype", "warehouse.transactionhistory", "transactiontype_id", "1", "0..N", "fk", ""),
    ("product.product", "warehouse.transactionhistory", "product_id", "1", "0..N", "fk", ""),
    ("sales.salesorder", "warehouse.transactionhistory", "reference_order_id", "1", "0..N", "logical", "stock movement caused by an order; line id is a second, nullable column"),
    # purchasing
    ("purchasing.vendor", "purchasing.purchaseorderheader", "vendor_id", "1", "0..N", "fk", ""),
    ("humanresources.employee", "purchasing.purchaseorderheader", "employee_id", "1", "0..N", "fk", "buyer who raised the order"),
    ("purchasing.purchaseorderheader", "purchasing.purchaseorderdetail", "purchaseorderheader_id", "1", "1..N", "logical", "1 to 4 lines per header (fan-out seeder)"),
    ("product.product", "purchasing.purchaseorderdetail", "product_id", "1", "0..N", "fk", ""),
    ("purchasing.purchaseorderheader", "purchasing.purchaseorderaudit", "purchaseorderheader_id", "1", "0..N", "logical", "audit trail created after the header (fan-out seeder)"),
    ("humanresources.employee", "purchasing.purchaseorderaudit", "employee_id", "1", "0..N", "fk", "who changed the order"),
    # marketing
    ("marketing.channel", "marketing.marketingcampaign", "channel_id", "1", "0..N", "fk", "not linked to sales.saleschannel"),
    ("marketing.marketingcampaign", "marketing.marketingadgroup", "campaign_id", "1", "0..N", "fk", ""),
    ("marketing.marketingadgroup", "marketing.advertise", "ad_group_id", "1", "0..N", "fk", ""),
    ("marketing.marketingcampaign", "marketing.dailyperformance", "campaign_id", "1", "0..N", "fk", "fact grain: ad x day"),
    ("marketing.marketingadgroup", "marketing.dailyperformance", "ad_group_id", "1", "0..N", "fk", ""),
    ("marketing.advertise", "marketing.dailyperformance", "ad_id", "1", "0..N", "fk", ""),
]

# many-to-many held inside a JSONB column, drawn dotted
JSON_LINKS = [
    ("sales.salesorder", "product.product", "order_items (JSONB)", "each order item carries a product_id; unnested to fact_sales_order_item in the lakehouse"),
]


# Hand-placed layout. Panels sit on a 3x3 grid chosen so that schemas that reference each other are neighbours:
#   humanresources | person  | sales
#   purchasing     | product | warehouse
#                  | marketing (no link to any other schema)
# Inside a panel each table has (column, row); halves are allowed. Parents sit towards the schemas they feed.
PANEL_GRID = {
    "humanresources": (0, 0),
    "person": (1, 0),
    "sales": (2, 0),
    "purchasing": (0, 1),
    "product": (1, 1),
    "warehouse": (2, 1),
    "marketing": (1, 2),
}
CELLS = {
    "humanresources.jobrole": (0, 0),
    "humanresources.department": (0, 1),
    "humanresources.employee": (1, 1),
    "person.stateprovince": (0, 0),
    "person.countryregion": (0, 1),
    "person.customer_email": (1, 0),
    "person.customer": (1, 1),
    "person.seller": (1, 2),
    "sales.saleschannel": (0, 0),
    "sales.ordereventlog": (1, 0),
    "sales.salesorder": (0, 1),
    "sales.specialoffer": (1, 1),
    "sales.returnorder": (0, 2),
    "sales.specialofferproduct": (1, 2),
    "purchasing.vendor": (0, 0),
    "purchasing.purchaseorderheader": (1, 0),
    "purchasing.purchaseorderdetail": (2, 0),
    "purchasing.purchaseorderaudit": (1, 1),
    "product.product": (0.5, 0),
    "product.productembedding": (1.5, 0),
    "product.productmodel": (0, 1),
    "product.productcategory": (1, 1),
    "warehouse.transactionhistory": (0, 0),
    "warehouse.transactiontype": (1, 0),
    "warehouse.productinventory": (0, 1),
    "warehouse.warehouselocation": (1, 1),
    "marketing.channel": (0, 0),
    "marketing.marketingcampaign": (1, 0),
    "marketing.marketingadgroup": (2, 0),
    "marketing.advertise": (3, 0),
    "marketing.dailyperformance": (2.5, 1),
}
GAP_X, GAP_Y = 70, 44  # between tables inside a panel
PANEL_PAD, PANEL_TITLE = 22, 44
PANEL_GAP_X, PANEL_GAP_Y = 70, 60  # between panels

PARENT_MARK = {"1": "teetee", "0..1": "teeodot"}
CHILD_MARK = {"0..N": "crowodot", "1..N": "crowtee", "0..1": "teeodot"}
STYLE = {"fk": "solid", "logical": "dashed"}


def port(col: str) -> str:
    return "c_" + col.split(" ")[0]


def first_pk(full: str) -> str:
    return next(c for k, c in TABLES[full][1] if k == "PK")


def check_relations() -> None:
    for parent, child, col, *_ in R:
        assert parent in TABLES and child in TABLES, (parent, child)
        assert any(c.split(" ")[0] == col for _, c in TABLES[child][1]), f"{child} has no column {col}"


def endpoints(nodes: dict, parent: str, child: str, col: str, pair_count: dict) -> tuple[str, str]:
    """Graphviz endpoint strings. Row-anchored (PK row to FK row, east/west side) for horizontal relations,
    self references and pairs with two relations; plain table-to-table for vertical ones, which routes cleaner."""
    if parent == child:
        return f'"{parent}":"{port(first_pk(parent))}":e', f'"{child}":"{port(col)}":e'
    (px, py), (cx, cy) = nodes[parent], nodes[child]
    double = pair_count[frozenset((parent, child))] > 1
    if not double and abs(cy - py) > abs(cx - px):
        return f'"{parent}"', f'"{child}"'
    ts, hs = ("e", "w") if cx > px else ("w", "e")
    return f'"{parent}":"{port(first_pk(parent))}":{ts}', f'"{child}":"{port(col)}":{hs}'


def short(name: str) -> str:
    return name.split(".", 1)[1]


def node_label(full: str) -> str:
    schema, name = full.split(".", 1)
    note, cols = TABLES[full]
    head = SCHEMAS[schema][1]
    rows = [f'<TR><TD BGCOLOR="{head}"><FONT POINT-SIZE="19"><B>{name}</B></FONT>' + (f'<BR/><FONT POINT-SIZE="12">{note}</FONT>' if note else "") + "</TD></TR>"]
    for kind, col in cols:
        tag = {"PK": "PK", "FK": "FK", "LK": "lk"}[kind]
        rows.append(f'<TR><TD ALIGN="LEFT" PORT="{port(col)}"><FONT POINT-SIZE="15">{tag}  {col}</FONT></TD></TR>')
    return '<<TABLE BORDER="0" CELLBORDER="1" CELLSPACING="0" CELLPADDING="4" BGCOLOR="white">' + "".join(rows) + "</TABLE>>"


def node_size(full: str) -> tuple[float, float]:
    """Rough size in points, only used to space the grid (Graphviz sizes the real node)."""
    note, cols = TABLES[full]
    w = max(len(short(full)) * 12.5 + 20, max(len(f"PK  {c}") for _, c in cols) * 8.4 + 20, len(note) * 6.6 + 20)
    h = 36 + (16 if note else 0) + len(cols) * 27
    return w, h


def axis_centres(items: dict[float, float], gap: float) -> dict[float, float]:
    """items: index -> extent. Returns index -> centre, with halves interpolated."""
    idx = sorted({int(i) for i in items} | {int(i) + 1 for i in items if i != int(i)})
    extent = {i: max([e for k, e in items.items() if int(k) == i or (k != int(k) and int(k) + 1 == i)] or [0]) for i in idx}
    centres, pos = {}, 0.0
    for i in idx:
        centres[i] = pos + extent[i] / 2
        pos += extent[i] + gap
    return centres


def place(coord: float, centres: dict[float, float], extent: dict[float, float], gap: float) -> float:
    lo = int(coord)
    if coord == lo:
        return centres[lo]
    nxt = lo + 1
    if nxt in centres:
        return (centres[lo] + centres[nxt]) / 2
    return centres[lo] + (extent[lo] + gap) / 2


def layout() -> tuple[dict[str, tuple[float, float]], dict[str, tuple[float, float, float, float]]]:
    """Returns node centres and panel boxes, in points, y growing downwards."""
    local: dict[str, dict[str, tuple[float, float]]] = {}
    panel_wh: dict[str, tuple[float, float]] = {}
    for schema in SCHEMAS:
        names = [n for n in CELLS if n.startswith(schema + ".")]
        cw: dict[float, float] = {}
        rh: dict[float, float] = {}
        for n in names:
            c, r = CELLS[n]
            w, h = node_size(n)
            cw[c] = max(cw.get(c, 0), w)
            rh[r] = max(rh.get(r, 0), h)
        ccent = axis_centres(cw, GAP_X)
        rcent = axis_centres(rh, GAP_Y)
        cext = {int(k): v for k, v in cw.items() if k == int(k)}
        rext = {int(k): v for k, v in rh.items() if k == int(k)}
        pos = {n: (place(CELLS[n][0], ccent, cext, GAP_X), place(CELLS[n][1], rcent, rext, GAP_Y)) for n in names}
        width = max(x + node_size(n)[0] / 2 for n, (x, _) in pos.items())
        height = max(y + node_size(n)[1] / 2 for n, (_, y) in pos.items())
        local[schema] = pos
        panel_wh[schema] = (width + 2 * PANEL_PAD, height + 2 * PANEL_PAD + PANEL_TITLE)

    gcols: dict[int, float] = {}
    grows: dict[int, float] = {}
    for s, (c, r) in PANEL_GRID.items():
        gcols[c] = max(gcols.get(c, 0), panel_wh[s][0])
        grows[r] = max(grows.get(r, 0), panel_wh[s][1])
    xs, ys, x0, y0 = {}, {}, 0.0, 0.0
    for c in sorted(gcols):
        xs[c] = x0
        x0 += gcols[c] + PANEL_GAP_X
    for r in sorted(grows):
        ys[r] = y0
        y0 += grows[r] + PANEL_GAP_Y

    nodes, boxes = {}, {}
    for s, (c, r) in PANEL_GRID.items():
        w, h = panel_wh[s]
        left = xs[c] + (gcols[c] - w) / 2  # centre the panel in its grid column
        top = ys[r]
        boxes[s] = (left, top, left + w, top + h)
        for n, (x, y) in local[s].items():
            nodes[n] = (left + PANEL_PAD + x, top + PANEL_PAD + PANEL_TITLE + y)
    return nodes, boxes


def build_dot() -> str:
    check_relations()
    nodes, boxes = layout()
    height = max(b[3] for b in boxes.values())
    flip = lambda y: height - y  # noqa: E731 - Graphviz y grows upwards
    out = [
        "digraph er {",
        '  graph [splines=true, fontname="Helvetica", pad=0.3];',
        '  node [shape=plain, fontname="Helvetica"];',
        '  edge [fontname="Helvetica", fontsize=13, color="#555555", arrowsize=1.1, penwidth=1.4, dir=both];',
    ]
    for schema, (fill, _) in SCHEMAS.items():
        x0, y0, x1, y1 = boxes[schema]
        out.append(
            f'  subgraph "cluster_{schema}" {{ label="{schema}"; labeljust=l; fontsize=28; style="rounded,filled"; '
            f'fillcolor="{fill}"; color="#999999"; bb="{x0:.1f},{flip(y1):.1f},{x1:.1f},{flip(y0):.1f}";'
        )
        for full in TABLES:
            if full.startswith(schema + "."):
                x, y = nodes[full]
                out.append(f'    "{full}" [label={node_label(full)}, pos="{x:.1f},{flip(y):.1f}"];')
        out.append("  }")
    pair_count: dict = {}
    for parent, child, *_ in R:
        pair_count[frozenset((parent, child))] = pair_count.get(frozenset((parent, child)), 0) + 1
    for parent, child, col, pside, cside, enf, _ in R:
        tail, head = endpoints(nodes, parent, child, col, pair_count)
        out.append(
            f"  {tail} -> {head} "
            f"[arrowtail={PARENT_MARK[pside]}, arrowhead={CHILD_MARK[cside]}, style={STYLE[enf]}];"
        )
    for parent, child, label, _ in JSON_LINKS:
        out.append(f'  "{parent}" -> "{child}" [arrowtail=crowodot, arrowhead=crowodot, style=dotted, label="{label}", color="#B25E00"];')
    out.append("}")
    return "\n".join(out)


def table_md() -> str:
    lines = [
        "| Parent (one side) | Child (many side) | Via column | Cardinality | Enforced by | Note |",
        "|---|---|---|---|---|---|",
    ]
    enforced = {"fk": "database FK", "logical": "seeder only", "json": "JSONB"}
    for parent, child, col, pside, cside, enf, note in R:
        lines.append(f"| `{parent}` | `{child}` | `{col}` | {pside} : {cside} | {enforced[enf]} | {note} |")
    for parent, child, label, note in JSON_LINKS:
        lines.append(f"| `{parent}` | `{child}` | `{label}` | 0..N : 0..N | JSONB | {note} |")
    return "\n".join(lines)


def main() -> None:
    dot = build_dot()
    (ASSETS / "er_model.dot").write_text(dot, encoding="utf-8")
    for fmt in ("png", "svg"):
        args = ["neato", "-n2", f"-T{fmt}", str(ASSETS / "er_model.dot"), "-o", str(ASSETS / f"er_model.{fmt}")]
        if fmt == "png":
            args.insert(1, "-Gdpi=96")
        subprocess.run(args, check=True)

    begin, end = "<!-- er:begin -->", "<!-- er:end -->"
    text = DOC.read_text(encoding="utf-8")
    head, rest = text.split(begin, 1)
    _, tail = rest.split(end, 1)
    DOC.write_text(f"{head}{begin}\n{table_md()}\n{end}{tail}", encoding="utf-8")
    fk = sum(1 for r in R if r[5] == "fk")
    print(f"tables={len(TABLES)} relations={len(R)} (db fk={fk}, logical={len(R) - fk}) + {len(JSON_LINKS)} json link")


if __name__ == "__main__":
    main()
