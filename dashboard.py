
import streamlit as st
import pandas as pd
import plotly.express as px
from pathlib import Path
from deltalake import DeltaTable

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
st.caption("🔄 Automatically refreshing every 30 seconds")

BASE = Path("delta_lake/gold")

@st.fragment(run_every="30s")
def display_dashboard():

    try:
        def read_gold(table_name):
            path = BASE / table_name
            dt = DeltaTable(str(path))
            return dt.to_pyarrow_table().to_pandas()

        business_df = read_gold("business_summary")
        product_df = read_gold("product_sales")
        customer_df = read_gold("customer_sales")

        if business_df.empty:
            st.warning("No business data available yet.")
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
                title="Top 10 Selling Products",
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
            title="Top 10 Customers by Spending",
            template="plotly_dark"
        )
        st.plotly_chart(fig, use_container_width=True)

        st.subheader("📦 Product Sales Details")
        st.dataframe(product_df, use_container_width=True)

        st.subheader("👤 Customer Sales Details")
        st.dataframe(customer_df, use_container_width=True)

        st.success("Dashboard loaded successfully!")

    except Exception as e:
        st.error(f"Could not load Gold Delta data: {e}")

display_dashboard()
