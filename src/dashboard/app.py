"""Vietnam air quality dashboard on MongoDB (Gold collections + latest_readings).

    streamlit run src/dashboard/app.py      # http://localhost:8501
"""

from pathlib import Path
import sys

import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.dashboard import common, ui  # noqa: E402
from src.dashboard.views import compare, forecast, live, overview, pipeline, standards, trends, world  # noqa: E402

st.set_page_config(page_title="Vietnam Air Quality", layout="wide", page_icon=":material/air:")
ui.theme()

try:
    common.db().command("ping")
except Exception as exc:
    st.error(f"Could not connect to MongoDB. {exc}. Start MongoDB with `docker compose -f docker-compose.serving.yml up -d`.")
    st.stop()

with st.sidebar:
    st.markdown("### Vietnam Air Quality")
    st.caption("Archived data · Vietnam time (UTC+7)")
    # attribution the providers' terms require (docs/cost-resources-compliance.md)
    st.caption("Data: [OpenAQ](https://openaq.org) and its data providers; "
               "[World Air Quality Index Project](https://waqi.info) and the originating EPA; "
               "weather data provided by [OpenWeather](https://openweathermap.org) (ODbL).")

nav = st.navigation({
    "Dashboard": [st.Page(overview.render, title="Overview", icon=":material/map:", default=True),
                ],
    "Analytics": [st.Page(trends.render, title="Trends and seasonality", icon=":material/trending_up:", url_path="xu-huong"),
                 st.Page(compare.render, title="Station comparison", icon=":material/compare_arrows:", url_path="so-sanh"),
                 st.Page(standards.render, title="VN vs. US AQI", icon=":material/balance:", url_path="chuan-aqi"),
                ],
    "Prediction": [st.Page(forecast.render, title="Forecasts and alerts", icon=":material/online_prediction:",
                         url_path="du-bao")],
    "Monitoring": [st.Page(world.render, title="Global map", icon=":material/public:", url_path="toan-cau"),
                st.Page(live.render, title="Latest readings", icon=":material/sensors:", url_path="truc-tiep"),
                ],
    "Engineering": [st.Page(pipeline.render, title="Data quality", icon=":material/database:", url_path="pipeline")],
})
nav.run()
