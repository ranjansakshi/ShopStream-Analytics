
import streamlit as st
import pandas as pd
import plotly.express as px
from pathlib import Path

st.set_page_config(
    page_title="ShopStream Analytics",
    page_icon="🛒",
    layout="wide"
)

st.markdown("""
<style>
.stApp {
    background-color: #0e1117;
    color: white;
}
[data-testid="stMetric"] {
    background-color: #1c2333;
    padding: 20px;
    border-radius: 12px;
}
h1, h2, h3 {
    color: white;
}
</style>
""", unsafe_allow_html=True)

st.title("🛒 ShopStream Analytics")
st.caption("Real-Time E-Commerce Data Pipeline Dashboard")
st.caption("Powered by Kafka, PySpark and Delta Lake")

BASE = Path(__file__).parent / "dashboard_data"

@st.fragment(run_every="30s")
def display_dashboard():
    try:
        business_df = pd.read_csv(BASE / "business_summary.csv")
        product_df = pd.read_csv(BASE / "product_sales.csv")
        customer_df = pd.read_csv(BASE / "customer_sales.csv")

        if business_df.empty:
            st.warning("No business data available.")
            return

        summary = business_df.iloc[0]

        st.subheader("📊 Business Overview")

        col1, col2, col3, col4 = st.columns(4)

        col1.metric("Total Orders", f"{int(summary['total_orders']):,}")
        col2.metric("Items Sold", f"{int(summary['total_items_sold']):,}")
        col3.metric("Total Revenue", f"₹{summary['total_revenue']:,.2f}")
        col4.metric("Average Order Value", f"₹{summary['average_order_value']:,.2f}")

        st.subheader("🏆 Product Analytics")

        left, right = st.columns(2)

        with left:
            fig = px.bar(
                product_df.sort_values("units_sold", ascending=False).head(10),
                x="product_name",
                y="units_sold",
                title="Top Selling Products",
                template="plotly_dark"
            )
            st.plotly_chart(fig, use_container_width=True)

        with right:
            fig = px.pie(
                product_df,
                names="product_name",
                values="total_revenue",
                title="Revenue by Product",
                template="plotly_dark"
            )
            st.plotly_chart(fig, use_container_width=True)

        st.subheader("👥 Customer Analytics")

        fig = px.bar(
            customer_df.sort_values("total_spent", ascending=False).head(10),
            x="customer_id",
            y="total_spent",
            title="Top Customers by Spending",
            template="plotly_dark"
        )
        st.plotly_chart(fig, use_container_width=True)

        st.subheader("📦 Product Sales Details")
        st.dataframe(product_df, use_container_width=True)

        st.subheader("👤 Customer Sales Details")
        st.dataframe(customer_df, use_container_width=True)

        st.success("Dashboard loaded successfully!")

    except FileNotFoundError:
        st.error("Dashboard CSV files are missing. Please export Gold data first.")

    except Exception as e:
        st.error(f"Could not load dashboard data: {e}")

display_dashboard()
