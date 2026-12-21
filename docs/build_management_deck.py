from __future__ import annotations

from pathlib import Path

from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_CONNECTOR, MSO_SHAPE
from pptx.enum.text import PP_ALIGN, MSO_ANCHOR
from pptx.util import Inches, Pt


OUTPUT_PATH = Path(__file__).with_name("CDEBite_Management_Briefing.pptx")
SLIDE_WIDTH = 13.333
SLIDE_HEIGHT = 7.5

INK = "142B32"
PAPER = "F5F3EE"
WHITE = "FFFFFF"
MINT = "A6D8C8"
TEAL = "227C78"
CORAL = "E26A53"
GOLD = "E6B64F"
SLATE = "63747A"
LINE = "D8DDD8"
PALE_MINT = "E4F0EB"
PALE_CORAL = "F5E5DF"
PALE_GOLD = "F5EEDB"
FONT = "Aptos"
DISPLAY_FONT = "Aptos Display"


def color(value: str) -> RGBColor:
    return RGBColor.from_string(value)


def add_rect(
    slide,
    x: float,
    y: float,
    width: float,
    height: float,
    fill: str,
    *,
    line: str | None = None,
    rounded: bool = False,
):
    shape_type = MSO_SHAPE.ROUNDED_RECTANGLE if rounded else MSO_SHAPE.RECTANGLE
    shape = slide.shapes.add_shape(
        shape_type, Inches(x), Inches(y), Inches(width), Inches(height)
    )
    shape.fill.solid()
    shape.fill.fore_color.rgb = color(fill)
    if line:
        shape.line.color.rgb = color(line)
        shape.line.width = Pt(1)
    else:
        shape.line.fill.background()
    return shape


def add_line(slide, x1: float, y1: float, x2: float, y2: float, shade: str = LINE):
    line = slide.shapes.add_connector(
        MSO_CONNECTOR.STRAIGHT,
        Inches(x1),
        Inches(y1),
        Inches(x2),
        Inches(y2),
    )
    line.line.color.rgb = color(shade)
    line.line.width = Pt(1.25)
    return line


def add_text(
    slide,
    x: float,
    y: float,
    width: float,
    height: float,
    value: str,
    *,
    size: float = 16,
    shade: str = INK,
    bold: bool = False,
    font: str = FONT,
    align=PP_ALIGN.LEFT,
    valign=MSO_ANCHOR.TOP,
    margin: float = 0,
    italic: bool = False,
):
    box = slide.shapes.add_textbox(
        Inches(x), Inches(y), Inches(width), Inches(height)
    )
    frame = box.text_frame
    frame.clear()
    frame.word_wrap = True
    frame.margin_left = Inches(margin)
    frame.margin_right = Inches(margin)
    frame.margin_top = Inches(margin)
    frame.margin_bottom = Inches(margin)
    frame.vertical_anchor = valign
    for index, line in enumerate(value.split("\n")):
        paragraph = frame.paragraphs[0] if index == 0 else frame.add_paragraph()
        paragraph.text = line
        paragraph.alignment = align
        paragraph.space_after = Pt(5)
        paragraph.line_spacing = 1.0
        for run in paragraph.runs:
            run.font.name = font
            run.font.size = Pt(size)
            run.font.bold = bold
            run.font.italic = italic
            run.font.color.rgb = color(shade)
    return box


def add_label(
    slide,
    x: float,
    y: float,
    value: str,
    *,
    shade: str = TEAL,
    width: float = 5.2,
):
    return add_text(
        slide,
        x,
        y,
        width,
        0.25,
        value.upper(),
        size=9,
        shade=shade,
        bold=True,
        font=FONT,
    )


def add_footer(slide, page: int, *, dark: bool = False):
    shade = "A8B6B7" if dark else SLATE
    add_line(slide, 0.55, 7.08, 12.78, 7.08, "334A50" if dark else LINE)
    add_text(slide, 0.58, 7.15, 5.5, 0.18, "CDEBITE  /  DATA PLATFORM", size=8, shade=shade, bold=True)
    add_text(slide, 12.2, 7.13, 0.55, 0.2, f"{page:02d}", size=9, shade=shade, align=PP_ALIGN.RIGHT)


def add_body_slide(pres: Presentation, page: int, kicker: str, title: str, subtitle: str = ""):
    slide = pres.slides.add_slide(pres.slide_layouts[6])
    slide.background.fill.solid()
    slide.background.fill.fore_color.rgb = color(PAPER)
    add_label(slide, 0.62, 0.38, kicker)
    add_text(slide, 0.62, 0.72, 12.1, 0.58, title, size=28, shade=INK, bold=True, font=DISPLAY_FONT)
    if subtitle:
        add_text(slide, 0.64, 1.35, 12.0, 0.36, subtitle, size=12, shade=SLATE)
    add_footer(slide, page)
    return slide


def add_bullet_list(slide, x, y, width, items, *, size=14, shade=INK, gap=0.46, bullet_color=TEAL):
    for index, item in enumerate(items):
        current_y = y + index * gap
        add_rect(slide, x, current_y + 0.11, 0.08, 0.08, bullet_color)
        add_text(slide, x + 0.2, current_y, width - 0.2, gap - 0.02, item, size=size, shade=shade)


def add_metric(slide, x, y, width, number, label, *, accent=TEAL, note=None):
    add_rect(slide, x, y, width, 1.3, WHITE, line=LINE)
    add_rect(slide, x, y, 0.08, 1.3, accent)
    add_text(slide, x + 0.24, y + 0.16, width - 0.4, 0.48, number, size=25, shade=INK, bold=True, font=DISPLAY_FONT)
    add_text(slide, x + 0.24, y + 0.7, width - 0.4, 0.3, label, size=11, shade=SLATE, bold=True)
    if note:
        add_text(slide, x + 0.24, y + 1.02, width - 0.4, 0.2, note, size=8, shade=SLATE)


def add_section_card(slide, x, y, width, height, heading, body, *, accent=TEAL, fill=WHITE, heading_size=15, body_size=12):
    add_rect(slide, x, y, width, height, fill, line=LINE)
    add_rect(slide, x, y, width, 0.07, accent)
    add_text(slide, x + 0.2, y + 0.19, width - 0.4, 0.34, heading, size=heading_size, shade=INK, bold=True)
    add_text(slide, x + 0.2, y + 0.61, width - 0.4, height - 0.74, body, size=body_size, shade=SLATE)


def add_flow_box(slide, x, y, width, height, heading, body, *, fill=WHITE, accent=TEAL):
    add_rect(slide, x, y, width, height, fill, line=LINE)
    add_rect(slide, x, y, 0.07, height, accent)
    add_text(slide, x + 0.16, y + 0.12, width - 0.28, 0.32, heading, size=11, shade=INK, bold=True)
    add_text(slide, x + 0.16, y + 0.5, width - 0.28, height - 0.58, body, size=9, shade=SLATE)


def slide_cover(pres: Presentation):
    slide = pres.slides.add_slide(pres.slide_layouts[6])
    slide.background.fill.solid()
    slide.background.fill.fore_color.rgb = color(INK)
    add_rect(slide, 0, 0, 0.16, SLIDE_HEIGHT, CORAL)
    add_label(slide, 0.82, 0.72, "Management briefing  /  21 December 2026", shade=MINT)
    add_text(slide, 0.82, 1.45, 7.6, 1.65, "From fragmented\ndata to decisions", size=38, shade=WHITE, bold=True, font=DISPLAY_FONT)
    add_text(slide, 0.85, 3.42, 6.7, 0.8, "CDEBite's multi-source analytics platform", size=20, shade=MINT, bold=True)
    add_text(slide, 0.85, 4.35, 6.7, 0.8, "A verified local-first platform with an optional, cost-controlled Redshift path.", size=15, shade="D6E0DD")
    add_line(slide, 0.86, 6.23, 7.42, 6.23, "486066")
    add_text(slide, 0.86, 6.42, 6.9, 0.3, "IMPLEMENTED PROTOTYPE  /  MEASURED RESULTS  /  OPEN DECISIONS", size=9, shade="A8B6B7", bold=True)

    # Three source streams converge on a central analytics output.
    stream_x = 8.7
    for idx, (label, shade) in enumerate((("POSTGRES", MINT), ("S3 EVENTS", GOLD), ("SHEETS", CORAL))):
        y = 2.0 + idx * 0.92
        add_rect(slide, stream_x, y, 2.1, 0.56, "203B42", line="486066")
        add_text(slide, stream_x + 0.14, y + 0.13, 1.8, 0.22, label, size=10, shade=shade, bold=True)
        add_line(slide, 10.83, y + 0.28, 11.55, 3.34, "6E8587")
    add_rect(slide, 11.58, 2.72, 1.14, 1.3, TEAL)
    add_text(slide, 11.69, 3.02, 0.95, 0.65, "TRUSTED\nMARTS", size=12, shade=WHITE, bold=True, align=PP_ALIGN.CENTER)
    add_footer(slide, 1, dark=True)
    return slide


def slide_problem(pres: Presentation):
    slide = add_body_slide(pres, 2, "01  /  Why change", "Four blind spots slow decisions", "The source data exists; the friction is joining, trusting, and interpreting it consistently.")
    problems = [
        ("01", "Profitability", "Payment retries, discounts, restaurant terms, refunds, and courier bonuses live in separate systems.", CORAL),
        ("02", "Delivery performance", "Late or cancelled orders lack a consistent view across preparation, pickup, transit, city, and courier coverage.", GOLD),
        ("03", "Marketing performance", "Promotion codes and funnel events are linkable, but attribution and conversion definitions are not yet decision-grade.", TEAL),
        ("04", "Trust and reconciliation", "Duplicate retries, late S3 partitions, inconsistent spreadsheets, and changing contracts create conflicting reports.", INK),
    ]
    for idx, (num, heading, body, accent) in enumerate(problems):
        y = 1.96 + idx * 1.12
        add_text(slide, 0.72, y + 0.05, 0.6, 0.36, num, size=18, shade=accent, bold=True, font=DISPLAY_FONT)
        add_text(slide, 1.54, y, 2.6, 0.35, heading, size=16, shade=INK, bold=True)
        add_text(slide, 4.1, y, 8.1, 0.7, body, size=13, shade=SLATE)
        if idx < len(problems) - 1:
            add_line(slide, 1.52, y + 0.86, 12.35, y + 0.86, LINE)
    return slide


def slide_inventory(pres: Presentation):
    slide = add_body_slide(pres, 3, "02  /  Source landscape", "One operating picture, 12 datasets", "Three source families; one shared analytical model.")
    columns = [
        (0.65, "01", "PostgreSQL", "6 transactional tables", "Users\nRestaurants\nOrders\nOrder items\nPayments\nCouriers", TEAL, PALE_MINT),
        (4.72, "02", "S3 Parquet", "2 event / telemetry streams", "App events\nDriver GPS pings\n\nPartitioned by date", CORAL, PALE_CORAL),
        (8.79, "03", "Google Sheets", "4 operational trackers", "Courier shifts\nMarketing campaigns\nRestaurant contracts\nSupport refunds", GOLD, PALE_GOLD),
    ]
    for x, number, heading, subhead, body, accent, tint in columns:
        add_rect(slide, x, 2.05, 3.85, 3.85, tint)
        add_text(slide, x + 0.24, 2.25, 0.6, 0.35, number, size=18, shade=accent, bold=True, font=DISPLAY_FONT)
        add_text(slide, x + 0.24, 2.77, 3.25, 0.35, heading, size=21, shade=INK, bold=True)
        add_text(slide, x + 0.24, 3.2, 3.25, 0.34, subhead, size=11, shade=SLATE, bold=True)
        add_line(slide, x + 0.24, 3.7, x + 3.55, 3.7, accent)
        add_text(slide, x + 0.24, 3.9, 3.25, 1.7, body, size=14, shade=INK)
    add_text(slide, 0.8, 6.24, 11.8, 0.42, "Observed data quality challenges: schema noise  /  retry duplicates  /  late-arriving files  /  temporal contract terms", size=12, shade=SLATE, align=PP_ALIGN.CENTER)
    return slide


def slide_architecture(pres: Presentation):
    slide = add_body_slide(pres, 4, "03  /  Platform design", "Local-first, cloud-enabled architecture", "Cost stays controlled by default; the warehouse path is explicitly opt-in.")
    # Source row.
    add_flow_box(slide, 0.72, 2.02, 2.32, 1.0, "SOURCE SYSTEMS", "PostgreSQL\nS3 Parquet\n4 Google Sheets", fill=WHITE, accent=CORAL)
    add_text(slide, 3.11, 2.32, 0.45, 0.26, ">", size=24, shade=SLATE, bold=True, align=PP_ALIGN.CENTER)
    add_flow_box(slide, 3.62, 2.02, 2.32, 1.0, "PYTHON EXTRACTORS", "Read-only connectors\nPrivate, versioned snapshots", fill=WHITE, accent=TEAL)
    add_text(slide, 6.02, 2.32, 0.45, 0.26, ">", size=24, shade=SLATE, bold=True, align=PP_ALIGN.CENTER)
    add_flow_box(slide, 6.52, 2.02, 2.32, 1.0, "AIRFLOW + QUALITY", "Manual DAG\nRefresh / reuse snapshots\nQuality gates", fill=WHITE, accent=GOLD)
    add_text(slide, 8.92, 2.32, 0.45, 0.26, ">", size=24, shade=SLATE, bold=True, align=PP_ALIGN.CENTER)
    add_flow_box(slide, 9.42, 2.02, 3.08, 1.0, "DBT MODELS", "Staging > intermediate > marts\nGrain and key tests", fill=WHITE, accent=INK)

    # Default path and optional cloud path.
    add_rect(slide, 0.72, 3.42, 5.7, 1.55, PALE_MINT)
    add_label(slide, 0.95, 3.63, "DEFAULT  /  local", shade=TEAL)
    add_text(slide, 0.95, 4.0, 5.15, 0.55, "Private Parquet snapshots  >  DuckDB  >  Finance, Operations, Marketing marts", size=15, shade=INK, bold=True)
    add_rect(slide, 6.77, 3.42, 5.73, 1.55, PALE_GOLD)
    add_label(slide, 7.0, 3.63, "OPTIONAL  /  AWS", shade=CORAL)
    add_text(slide, 7.0, 4.0, 5.2, 0.75, "Project S3 staging  >  Redshift COPY  >  Fargate dbt build\nRuns only when `run_redshift=true`", size=14, shade=INK, bold=True)
    add_text(slide, 0.9, 5.45, 11.65, 0.45, "CI/CD: GitHub Actions validates every PR; pushes to main assume an OIDC role and publish the runner image to ECR.", size=13, shade=SLATE, align=PP_ALIGN.CENTER)
    add_text(slide, 0.9, 6.0, 11.65, 0.34, "Redshift is private; source account access and project infrastructure use separate AWS identities.", size=11, shade=SLATE, align=PP_ALIGN.CENTER)
    return slide


def slide_controls(pres: Presentation):
    slide = add_body_slide(pres, 5, "04  /  Trust by design", "Controls are built into the workflow", "The pipeline prefers traceability and safe retries over silent cleanup or destructive defaults.")
    cards = [
        (0.72, 2.02, "Idempotent ingestion", "Content hashes skip unchanged snapshots. Source S3 copies preserve source bytes and capture metadata.", TEAL, PALE_MINT),
        (6.82, 2.02, "Quality gates", "Staging validation runs before dbt; quality errors stop downstream builds. Tests assert key and grain expectations.", GOLD, PALE_GOLD),
        (0.72, 4.14, "Sensitive data handling", "Local raw snapshots are private. Credentials stay outside source control; workloads use IAM roles or OIDC.", CORAL, PALE_CORAL),
        (6.82, 4.14, "Least privilege", "Separate source-reader and raw-writer identities. Redshift and ECR permissions are prefix/repository scoped.", INK, WHITE),
    ]
    for x, y, heading, body, accent, tint in cards:
        add_section_card(slide, x, y, 5.78, 1.72, heading, body, accent=accent, fill=tint, heading_size=15, body_size=12)
    return slide


def slide_models(pres: Presentation):
    slide = add_body_slide(pres, 6, "05  /  Analytics products", "Three marts answer different questions", "Each product preserves its natural grain to avoid overstating totals in joins.")
    products = [
        (0.72, "FINANCE", "Order contribution", "One row per order\nOne row per payment attempt", "Commission, refunds, discounts, payment retries, and courier bonuses are reconciled before contribution is calculated.", TEAL, PALE_MINT),
        (4.77, "OPERATIONS", "Delivery lifecycle", "One row per order\nDaily city / cuisine rollups", "Order-to-prep, prep-to-pickup, and pickup-to-delivery durations connect order events with courier GPS coverage.", CORAL, PALE_CORAL),
        (8.82, "MARKETING", "Promo + stage coverage", "One row per promo/day\nOne row per ordered day", "Campaign codes link to checkout and order events; observed event stages reveal data coverage, not causal lift.", GOLD, PALE_GOLD),
    ]
    for x, label, heading, grain, body, accent, tint in products:
        add_rect(slide, x, 2.05, 3.78, 3.82, tint)
        add_label(slide, x + 0.22, 2.28, label, shade=accent, width=3.25)
        add_text(slide, x + 0.22, 2.7, 3.25, 0.58, heading, size=19, shade=INK, bold=True)
        add_text(slide, x + 0.22, 3.42, 3.25, 0.62, grain, size=11, shade=accent, bold=True)
        add_line(slide, x + 0.22, 4.18, x + 3.45, 4.18, accent)
        add_text(slide, x + 0.22, 4.43, 3.22, 1.1, body, size=12, shade=SLATE)
    add_text(slide, 0.85, 6.18, 11.6, 0.36, "Modeling rule: aggregate child-grain facts before joining them to order-grain measures.", size=12, shade=SLATE, bold=True, align=PP_ALIGN.CENTER)
    return slide


def slide_source_evidence(pres: Presentation):
    slide = add_body_slide(pres, 7, "06  /  Verified ingestion", "A real refresh, measured", "Manual Airflow run on 21 Dec 2026  /  sources refreshed  /  no publication or warehouse task triggered.")
    add_metric(slide, 0.72, 2.0, 3.82, "6", "PostgreSQL tables", accent=TEAL, note="15,500 orders  /  17,327 payment attempts")
    add_metric(slide, 4.76, 2.0, 3.82, "62", "S3 source objects", accent=CORAL, note="31 app-events  /  31 GPS pings  /  none downloaded")
    add_metric(slide, 8.8, 2.0, 3.82, "4", "Google Sheets", accent=GOLD, note="3,472 shifts  /  5 campaigns  /  240 contracts  /  662 refunds")

    add_rect(slide, 0.72, 3.8, 11.9, 1.68, WHITE, line=LINE)
    add_label(slide, 0.96, 4.02, "Run outcome", shade=TEAL)
    add_text(slide, 0.96, 4.4, 3.2, 0.55, "All source tasks\nsucceeded", size=17, shade=INK, bold=True)
    add_line(slide, 4.26, 4.11, 4.26, 5.18, LINE)
    add_text(slide, 4.55, 4.2, 3.2, 0.8, "All snapshots matched the existing local versions; every extractor reported unchanged data.", size=13, shade=SLATE)
    add_line(slide, 8.05, 4.11, 8.05, 5.18, LINE)
    add_text(slide, 8.35, 4.2, 3.85, 0.8, "Local staging quality checks and dbt build/tests passed. Raw S3 publishing and Redshift were explicitly off.", size=13, shade=SLATE)
    add_text(slide, 0.9, 5.93, 11.5, 0.55, "Counts describe the supplied snapshot on that run; they are not guarantees of future source contents.", size=11, shade=SLATE, italic=True, align=PP_ALIGN.CENTER)
    return slide


def slide_warehouse_results(pres: Presentation):
    slide = add_body_slide(pres, 8, "07  /  Warehouse proof", "Local and Redshift aggregates reconciled", "A full Redshift dbt build passed; independent aggregate checks matched local DuckDB.")
    add_metric(slide, 0.72, 2.0, 2.88, "33 / 33", "dbt models + tests", accent=TEAL, note="0 warnings  /  0 errors  /  0 skips")
    add_metric(slide, 3.76, 2.0, 2.88, "15,500", "Order-grain rows", accent=CORAL, note="Distinct order keys match")
    add_metric(slide, 6.8, 2.0, 2.88, "17,327", "Payment attempts", accent=GOLD, note="Distinct payment keys match")
    add_metric(slide, 9.84, 2.0, 2.78, "0", "Duplicate daily grains", accent=INK, note="Delivery / promo / session marts")

    add_rect(slide, 0.72, 3.84, 5.76, 1.67, PALE_MINT)
    add_label(slide, 0.98, 4.08, "Finance metrics  /  matched", shade=TEAL)
    add_text(slide, 0.98, 4.47, 5.1, 0.75, "EUR 184,760.03\nAssumed commission", size=17, shade=INK, bold=True)
    add_text(slide, 0.98, 5.19, 5.1, 0.25, "EUR 150,304.40 contribution before courier bonus", size=11, shade=SLATE)

    add_rect(slide, 6.78, 3.84, 5.84, 1.67, PALE_GOLD)
    add_label(slide, 7.04, 4.08, "Payment attempts  /  matched", shade=CORAL)
    add_text(slide, 7.04, 4.47, 5.1, 0.75, "14,402 successful\n2,925 failed", size=17, shade=INK, bold=True)
    add_text(slide, 7.04, 5.19, 5.1, 0.25, "Attempt-level outcomes; not order-level failure rate", size=11, shade=SLATE)
    add_text(slide, 0.88, 5.91, 11.6, 0.55, "Aggregate row counts, distinct keys, totals, and duplicate-grain checks matched; this was not a row-by-row checksum.", size=11, shade=SLATE, italic=True, align=PP_ALIGN.CENTER)
    return slide


def slide_delivery(pres: Presentation):
    slide = add_body_slide(pres, 9, "08  /  Delivery + economics", "The cloud path is real, controlled, and opt-in", "A successful end-to-end run loaded staged Parquet and built Redshift analytics through Fargate.")
    stages = [
        (0.78, "01", "PR validation", "Lint, unit tests, dbt parse, Terraform validate, image build", TEAL),
        (3.92, "02", "Main push", "OIDC role assumed\nNo long-lived AWS key", CORAL),
        (7.06, "03", "ECR publish", "Commit SHA + latest\nScoped to runner repo", GOLD),
        (10.2, "04", "Airflow opt-in", "Publish staging, bootstrap role, run Fargate dbt", INK),
    ]
    for x, num, heading, body, accent in stages:
        add_rect(slide, x, 2.05, 2.35, 1.5, WHITE, line=LINE)
        add_text(slide, x + 0.18, 2.2, 0.45, 0.28, num, size=12, shade=accent, bold=True)
        add_text(slide, x + 0.18, 2.62, 2.0, 0.35, heading, size=15, shade=INK, bold=True)
        add_text(slide, x + 0.18, 3.05, 2.0, 0.42, body, size=10, shade=SLATE)
    for x in (3.3, 6.44, 9.58):
        add_text(slide, x, 2.64, 0.45, 0.3, ">", size=22, shade=SLATE, bold=True, align=PP_ALIGN.CENTER)

    add_section_card(slide, 0.78, 4.05, 5.65, 1.58, "Identity boundary", "Source profile reads source data; project profile owns infrastructure. OIDC is restricted to the immutable repository subject on main.", accent=TEAL, fill=PALE_MINT, heading_size=14, body_size=11)
    add_section_card(slide, 6.82, 4.05, 5.65, 1.58, "Cost guardrail", "Redshift is private, 4 RPUs, and limited to 100 RPU-hours/month with deactivation at the cap. No Fargate task starts unless requested.", accent=CORAL, fill=PALE_CORAL, heading_size=14, body_size=11)
    add_text(slide, 0.9, 5.93, 11.55, 0.4, "CI publishes the container image; infrastructure deployment remains a reviewed Terraform operation.", size=12, shade=SLATE, bold=True, align=PP_ALIGN.CENTER)
    return slide


def slide_limitations(pres: Presentation):
    slide = add_body_slide(pres, 10, "09  /  Interpret with care", "Measured does not mean assumption-free", "The platform makes assumptions visible; business owners still need to approve definitions before decisions rely on them.")
    limitations = [
        ("Contribution is provisional", "Commission uses observed contract rates; discount/refund treatment is assumed. The measure excludes allocated courier base pay and payment-processing fees.", CORAL),
        ("Promotions are linked, not causal", "Promo events match source codes and orders; the data does not establish eligibility, funding, incrementality, or campaign lift.", GOLD),
        ("Funnel population is incomplete", "The observed event extract contains ordered sessions, not non-converting sessions. It cannot estimate overall app-to-order conversion or unbiased drop-off.", TEAL),
        ("Prototype operations are manual", "Airflow runs on demand locally. Scheduling, production alerting, incremental extraction, and late-arrival reprocessing need further productionization.", INK),
    ]
    for idx, (heading, body, accent) in enumerate(limitations):
        y = 1.98 + idx * 1.12
        add_rect(slide, 0.78, y + 0.02, 0.12, 0.77, accent)
        add_text(slide, 1.08, y, 3.3, 0.36, heading, size=15, shade=INK, bold=True)
        add_text(slide, 4.26, y, 8.0, 0.72, body, size=12, shade=SLATE)
        if idx < 3:
            add_line(slide, 1.08, y + 0.91, 12.24, y + 0.91, LINE)
    return slide


def slide_next(pres: Presentation):
    slide = add_body_slide(pres, 11, "10  /  Recommendation", "Turn the prototype into an operating decision system", "A short set of decisions will unlock the next production increment.")
    steps = [
        ("01", "Agree metric ownership", "Finance approves contribution assumptions; Marketing defines attribution and eligible conversion populations.", TEAL),
        ("02", "Close measurement gaps", "Capture non-converting sessions and verify event completeness before publishing conversion rates.", CORAL),
        ("03", "Productionize operations", "Add schedule, alerting, incremental/watermark strategy, and recovery tests for late-arriving data.", GOLD),
        ("04", "Govern cost and retention", "Set approved retention, monitor AWS spend, and keep Redshift/Fargate opt-in until workload demand is clear.", INK),
    ]
    for index, (number, heading, body, accent) in enumerate(steps):
        x = 0.78 + (index % 2) * 6.05
        y = 2.0 + (index // 2) * 1.82
        add_rect(slide, x, y, 5.62, 1.44, WHITE, line=LINE)
        add_text(slide, x + 0.2, y + 0.2, 0.58, 0.36, number, size=17, shade=accent, bold=True, font=DISPLAY_FONT)
        add_text(slide, x + 0.92, y + 0.19, 4.3, 0.36, heading, size=15, shade=INK, bold=True)
        add_text(slide, x + 0.92, y + 0.64, 4.35, 0.58, body, size=11, shade=SLATE)
    add_rect(slide, 0.78, 6.0, 11.68, 0.48, INK)
    add_text(slide, 0.98, 6.12, 11.25, 0.22, "Outcome: trusted shared metrics, explicit assumptions, and a cost-aware path to production.", size=12, shade=WHITE, bold=True, align=PP_ALIGN.CENTER)
    return slide


def build_deck() -> Path:
    presentation = Presentation()
    presentation.slide_width = Inches(SLIDE_WIDTH)
    presentation.slide_height = Inches(SLIDE_HEIGHT)
    presentation.core_properties.title = "CDEBite Data Platform - Management Briefing"
    presentation.core_properties.subject = "Unified multi-source ingestion and dimensional analytics"
    presentation.core_properties.author = "CDEBite Data Engineering"
    presentation.core_properties.keywords = "CDEBite, analytics engineering, data platform, Redshift, dbt, Airflow"

    slide_cover(presentation)
    slide_problem(presentation)
    slide_inventory(presentation)
    slide_architecture(presentation)
    slide_controls(presentation)
    slide_models(presentation)
    slide_source_evidence(presentation)
    slide_warehouse_results(presentation)
    slide_delivery(presentation)
    slide_limitations(presentation)
    slide_next(presentation)

    presentation.save(OUTPUT_PATH)
    return OUTPUT_PATH


if __name__ == "__main__":
    print(build_deck())