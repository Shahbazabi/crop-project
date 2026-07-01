# =====================================
# Crop Trend Dashboard (FINAL WORKING)
# =====================================

import streamlit as st
import pandas as pd
import glob
import os

# -------------------------------
# Page Config
# -------------------------------
st.set_page_config(page_title="Crop Trend Dashboard", layout="wide")

st.title("🌾 Crop Production Trend Dashboard")

# -------------------------------
# Load Data (FIXED ✅)
# -------------------------------
folder_path = "output_trend"

if not os.path.exists(folder_path):
    st.error("❌ 'output_trend' folder not found. Run Spark job first.")
    st.stop()

files = glob.glob(os.path.join(folder_path, "part-*.csv"))

if len(files) == 0:
    st.error("❌ No CSV files found in output_trend. Run Spark job again.")
    st.stop()

# Read all Spark output files
df = pd.concat([pd.read_csv(f) for f in files], ignore_index=True)

# -------------------------------
# Clean Column Names
# -------------------------------
df.columns = [c.replace(" ", "_") for c in df.columns]

# -------------------------------
# Show Data
# -------------------------------
st.subheader("📊 Dataset Preview")
st.dataframe(df)

# -------------------------------
# Sidebar Filters
# -------------------------------
st.sidebar.header("🔍 Filter Options")

selected_crop = st.sidebar.multiselect(
    "Select Crop",
    options=df["Crop"].unique(),
    default=df["Crop"].unique()
)

df_filtered = df[df["Crop"].isin(selected_crop)]

# -------------------------------
# KPI Metrics
# -------------------------------
st.subheader("📈 Key Metrics")

col1, col2, col3 = st.columns(3)

col1.metric("Total Crops", len(df_filtered))
col2.metric(
    "Increasing Crops",
    len(df_filtered[df_filtered["Trend"] == "Increasing"])
)
col3.metric(
    "Declining Crops",
    len(df_filtered[df_filtered["Trend"] == "Decreasing"])
)

# -------------------------------
# Trend Distribution
# -------------------------------
st.subheader("📊 Trend Distribution")

trend_counts = df_filtered["Smart_Trend"].value_counts()

st.bar_chart(trend_counts)

# -------------------------------
# Avg Growth Chart
# -------------------------------
st.subheader("📉 Average Growth by Crop")

st.bar_chart(
    df_filtered.set_index("Crop")["Avg_Growth"]
)

# -------------------------------
# Production Comparison
# -------------------------------
st.subheader("📊 Production (Start vs End)")

if "P1" in df_filtered.columns and "P5" in df_filtered.columns:
    prod_df = df_filtered.set_index("Crop")[["P1", "P5"]]
    st.bar_chart(prod_df)
else:
    st.warning("Production columns not found (P1, P5)")

# -------------------------------
# Download Option
# -------------------------------
st.subheader("📥 Download Data")

csv = df_filtered.to_csv(index=False).encode("utf-8")

st.download_button(
    label="Download CSV",
    data=csv,
    file_name="trend_output.csv",
    mime="text/csv"
)

# -------------------------------
# Footer
# -------------------------------
st.markdown("---")
