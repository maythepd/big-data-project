"""Live-only entry point for the isolated demo database."""
from pathlib import Path
import sys

import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.dashboard.views.live import render

st.set_page_config(page_title="OpenAQ · Kubernetes demo", layout="wide")
st.caption("Kubernetes · openaq-demo  /  Kafka → Spark Structured Streaming → MongoDB  /  "
           "Dữ liệu giả lập theo schema OpenAQ")
render()
st.caption("Bản đồ nền © Esri và các nhà cung cấp dữ liệu.")
