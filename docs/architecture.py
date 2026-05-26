"""Architecture diagram generator (regenerate with `python docs/architecture.py`).

Uses mingrammer/diagrams. Install: `pip install diagrams`.
Requires Graphviz: `brew install graphviz` (macOS) or apt-equivalent.

Outputs: docs/architecture.png
"""
from diagrams import Diagram, Cluster, Edge
from diagrams.aws.storage import S3
from diagrams.aws.iot import IotMqtt, IotCore
from diagrams.aws.database import Database
from diagrams.aws.compute import Compute
from diagrams.aws.analytics import Kinesis, Glue
from diagrams.onprem.queue import Kafka
from diagrams.onprem.database import Postgresql, Mssql
from diagrams.onprem.client import Client, User
from diagrams.programming.framework import Flask  # generic stand-in
from diagrams.generic.storage import Storage
from diagrams.generic.compute import Rack
from diagrams.aws.analytics import EMR as Spark  # use EMR icon as Spark/DLT stand-in

GRAPH_ATTR = {
    "fontname": "Helvetica",
    "fontsize": "14",
    "bgcolor": "white",
    "pad": "0.4",
    "splines": "spline",
    "nodesep": "0.6",
    "ranksep": "0.9",
}

NODE_ATTR = {
    "fontname": "Helvetica",
    "fontsize": "11",
}


with Diagram(
    "Databricks Manufacturing OEE — End-to-End Architecture",
    filename="docs/architecture",
    show=False,
    direction="LR",
    graph_attr=GRAPH_ATTR,
    node_attr=NODE_ATTR,
):
    # ── Sources (left)
    with Cluster("Plant data sources", graph_attr={"bgcolor": "#fff3e0"}):
        plc = Rack("PLC / SCADA\n(OPC-UA, Modbus)")
        mes = Mssql("MES\n(SQL Server)")
        erp = Database("ERP / SAP S/4")
        cams = IotCore("Inspection\ncameras")
        docs = Storage("SOP / spec\nPDFs")

    # ── Ingestion (middle-left)
    with Cluster("Ingestion patterns", graph_attr={"bgcolor": "#e3f2fd"}):
        zerobus = Kinesis("Zerobus\n(streaming, managed)")
        mqtt = IotMqtt("MQTT bridge\n→ Zerobus")
        autoloader = Compute("Auto Loader\n(files → Delta)")
        lfc = Glue("Lakeflow Connect\n(SaaS + DB)")
        jdbc = Compute("JDBC pull\n(legacy DBs)")
        binary = Storage("Auto Loader\nbinaryFile\n(images/PDFs)")

    # ── Storage / Medallion (center)
    with Cluster("Unity Catalog · Medallion", graph_attr={"bgcolor": "#e8f5e9"}):
        with Cluster("Bronze\n(raw, append-only)"):
            bronze_plc = S3("plc_telemetry")
            bronze_mes = S3("mes_events")
            bronze_erp = S3("erp_orders")
            bronze_img = S3("quality_images")

        with Cluster("Silver\n(cleaned, classified)"):
            silver_eq = S3("equipment_events")
            silver_dt = S3("downtime_reasons")
            silver_q = S3("quality_inspections")
            silver_sh = S3("shifts")

        with Cluster("Gold\n(KPIs)"):
            gold_oee = S3("oee_by_shift")
            gold_pareto = S3("downtime_pareto")
            gold_fpy = S3("first_pass_yield")

    # ── Pipeline orchestrator
    dlt = Spark("Lakeflow\nDeclarative\nPipelines (DLT)")

    # ── Consumption (right)
    with Cluster("Consumption", graph_attr={"bgcolor": "#fce4ec"}):
        genie = Client("AI/BI Genie\n(NL→SQL)")
        dashboard = Client("Lakeview\ndashboard")
        app = Client("Databricks App\n(floor view)")
        alerts = Client("Alerts\n(SQL alerts)")

    # ── Personas
    with Cluster("Users", graph_attr={"bgcolor": "#f3e5f5"}):
        supervisor = User("Shift\nsupervisor")
        engineer = User("CI / Quality\nengineer")
        manager = User("Plant\nmanager")

    # Source → Ingestion
    plc  >> Edge(label="OPC-UA") >> mqtt
    plc  >> Edge(label="direct\nKafka") >> zerobus
    mes  >> Edge(label="files") >> autoloader
    mes  >> Edge(label="CDC") >> lfc
    erp  >> Edge(label="ODP") >> lfc
    erp  >> Edge(label="legacy") >> jdbc
    cams >> Edge(label="image\ndrops") >> binary
    docs >> Edge(label="PDF\ndrops") >> binary

    # Ingestion → Bronze
    mqtt       >> bronze_plc
    zerobus    >> bronze_plc
    autoloader >> bronze_mes
    lfc        >> bronze_erp
    jdbc       >> bronze_erp
    binary     >> bronze_img

    # Bronze → Silver (via DLT)
    [bronze_plc, bronze_mes] >> dlt >> [silver_eq, silver_dt, silver_sh]
    bronze_img >> dlt >> silver_q

    # Silver → Gold (via DLT)
    [silver_eq, silver_dt, silver_sh] >> dlt >> [gold_oee, gold_pareto]
    silver_q >> dlt >> gold_fpy

    # Gold → Consumption
    gold_oee >> [genie, dashboard, app, alerts]
    gold_pareto >> [genie, dashboard]
    gold_fpy >> [genie, dashboard]

    # Consumption → Users
    genie     >> [supervisor, engineer, manager]
    dashboard >> [supervisor, manager]
    app       >> supervisor
    alerts    >> [supervisor, manager]
