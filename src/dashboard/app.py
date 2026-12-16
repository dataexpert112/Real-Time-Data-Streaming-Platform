import os
import time

import pandas as pd
import plotly.express as px
import psycopg
import streamlit as st


def connect():
    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "streaming"),
        user=os.getenv("POSTGRES_USER", "streaming"),
        password=os.getenv("POSTGRES_PASSWORD", "streaming"),
    )


def query(sql: str) -> pd.DataFrame:
    with connect() as connection:
        return pd.read_sql(sql, connection)


st.set_page_config(page_title="Real-Time Streaming Platform", layout="wide")
st.title("Real-Time Data Streaming Platform")

refresh = st.sidebar.slider("Refresh interval (seconds)", 5, 60, 10)

tab_overview, tab_orders, tab_payments, tab_activity, tab_inventory, tab_shipments = st.tabs(
    ["Overview", "Orders", "Payments", "Customer Activity", "Inventory", "Shipments"]
)

try:
    with tab_overview:
        col1, col2, col3, col4 = st.columns(4)
        orders = query("SELECT COUNT(*) AS value FROM orders").iloc[0]["value"]
        sales = query("SELECT COALESCE(SUM(total_amount),0) AS value FROM orders").iloc[0]["value"]
        failures = query("SELECT COUNT(*) AS value FROM payments WHERE payment_status='failed'").iloc[0]["value"]
        customers = query("SELECT COUNT(DISTINCT customer_id) AS value FROM customer_activity").iloc[0]["value"]
        col1.metric("Total Orders", f"{int(orders):,}")
        col2.metric("Total Sales", f"${float(sales):,.2f}")
        col3.metric("Payment Failures", f"{int(failures):,}")
        col4.metric("Active Customers", f"{int(customers):,}")

    with tab_orders:
        data = query("SELECT order_timestamp, total_amount FROM orders ORDER BY order_timestamp DESC LIMIT 500")
        if not data.empty:
            data["order_timestamp"] = pd.to_datetime(data["order_timestamp"])
            st.plotly_chart(px.line(data, x="order_timestamp", y="total_amount", title="Recent Order Values"), use_container_width=True)
        st.dataframe(query("SELECT * FROM orders ORDER BY processed_at DESC LIMIT 100"), use_container_width=True)

    with tab_payments:
        data = query("SELECT payment_status, COUNT(*) AS count FROM payments GROUP BY payment_status")
        if not data.empty:
            st.plotly_chart(px.pie(data, names="payment_status", values="count", title="Payment Status"), use_container_width=True)

    with tab_activity:
        data = query("SELECT activity_type, COUNT(*) AS count FROM customer_activity GROUP BY activity_type")
        if not data.empty:
            st.plotly_chart(px.bar(data, x="activity_type", y="count"), use_container_width=True)

    with tab_inventory:
        data = query("SELECT product_id, available_quantity FROM inventory_updates ORDER BY processed_at DESC LIMIT 100")
        if not data.empty:
            st.plotly_chart(px.histogram(data, x="available_quantity", title="Available Inventory"), use_container_width=True)

    with tab_shipments:
        data = query("SELECT shipment_status, COUNT(*) AS count FROM shipment_events GROUP BY shipment_status")
        if not data.empty:
            st.plotly_chart(px.pie(data, names="shipment_status", values="count", title="Shipment Status"), use_container_width=True)
except Exception as exc:
    st.error(f"Dashboard cannot read PostgreSQL: {exc}")

time.sleep(refresh)
st.rerun()
