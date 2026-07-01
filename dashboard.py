import streamlit as st
import pandas as pd
import os

st.title("🌾 Real-Time Crop Prediction Dashboard")

if os.path.exists("output"):
    files = os.listdir("output")
    if files:
        df = pd.read_csv("output/" + files[-1])
        st.write(df)
        st.line_chart(df["prediction"])
    else:
        st.write("No data yet...")
else:
    st.write("Output folder not found")
