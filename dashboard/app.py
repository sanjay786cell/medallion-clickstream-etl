import streamlit as st
import pandas as pd
import numpy as np
import plotly.express as px
import plotly.graph_objects as go
import os
from sqlalchemy import create_engine

# --- Page Configuration ---
st.set_page_config(
    page_title="OmniStream Clickstream Analytics",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded"
)

# --- Premium Custom Styling (Vibrant Dark Theme) ---
st.markdown("""
<style>
    /* Main Background & Fonts */
    .stApp {
        background-color: #0d1117;
        color: #c9d1d9;
        font-family: 'Inter', sans-serif;
    }
    
    /* Header/Title block */
    .main-title {
        color: #ffffff;
        font-size: 2.8rem;
        font-weight: 800;
        margin-bottom: 0.2rem;
        background: linear-gradient(90deg, #58a6ff, #bc8cff);
        -webkit-background-clip: text;
        -webkit-text-fill-color: transparent;
    }
    .subtitle {
        color: #8b949e;
        font-size: 1.1rem;
        margin-bottom: 2rem;
    }
    
    /* Premium Glassmorphic Cards */
    div[data-testid="metric-container"] {
        background-color: #161b22;
        border: 1px solid #30363d;
        border-radius: 12px;
        padding: 1.2rem 1.5rem;
        box-shadow: 0 4px 12px rgba(0,0,0,0.15);
        transition: transform 0.2s ease-in-out;
    }
    div[data-testid="metric-container"]:hover {
        transform: translateY(-2px);
        border-color: #58a6ff;
    }
    div[data-testid="stMetricValue"] {
        color: #ffffff !important;
        font-size: 2rem;
        font-weight: 700;
    }
    div[data-testid="stMetricLabel"] {
        color: #8b949e !important;
        font-size: 0.9rem;
        text-transform: uppercase;
        letter-spacing: 0.05em;
    }
</style>
""", unsafe_allow_html=True)

# --- Database Helper functions ---
def get_db_connection():
    """Create connection engine using environment variables."""
    db_user = os.getenv("DB_USER", "postgres")
    db_password = os.getenv("DB_PASSWORD", "postgres")
    db_host = os.getenv("DB_HOST", "localhost")
    db_port = os.getenv("DB_PORT", "5432")
    db_name = os.getenv("DB_NAME", "warehouse")
    
    conn_str = f"postgresql://{db_user}:{db_password}@{db_host}:{db_port}/{db_name}"
    return create_engine(conn_str)

@st.cache_data(ttl=10) # Cache data for 10 seconds, automatic refresh on reload
def load_gold_data(table_name: str) -> pd.DataFrame:
    """Helper to load tables from Postgres."""
    try:
        engine = get_db_connection()
        query = f"SELECT * FROM {table_name}"
        return pd.read_sql(query, engine)
    except Exception as e:
        # Table might not exist yet if the pipeline hasn't run
        return pd.DataFrame()

# --- App Layout & Title ---
st.markdown("<h1 class='main-title'>OMNISTREAM ANALYTICS</h1>", unsafe_allow_html=True)
st.markdown("<p class='subtitle'>Production-Grade Medallion Data Pipeline & Event Lakehouse Insights</p>", unsafe_allow_html=True)

# Load datasets
df_rev = load_gold_data("gold_revenue_by_category")
df_funnel = load_gold_data("gold_conversion_funnel")
df_sessions = load_gold_data("gold_session_metrics")
df_geo = load_gold_data("gold_geo_analytics")

# Check if tables are loaded/populated
if df_rev.empty or df_funnel.empty or df_sessions.empty or df_geo.empty:
    st.warning("⚠️ No data detected in the PostgreSQL OLAP Database warehouse.")
    
    st.info("""
    ### 🚀 Getting Started & Populating the Warehouse:
    
    1. **Log in to Airflow UI** at `http://localhost:8080` (Credentials: **admin** / **admin**).
    2. **Unpause** the `omnistream_medallion_pipeline` DAG.
    3. **Trigger the DAG** to run the PySpark pipeline. The DAG will:
        - Generate realistic user clickstream event streams.
        - Ingest raw JSON logs to the **Bronze Layer** (Parquet).
        - Deduplicate, clean, and enrich browser/country metadata in the **Silver Layer** (Parquet).
        - Build Star-Schema business analytics summaries in the **Gold Layer** and write them to this database.
    4. **Refresh this dashboard** once the pipeline tasks complete!
    """)
    
    # Showcase fallback mock visual placeholders so the layout can be previewed!
    st.markdown("---")
    st.subheader("💡 Dashboard Preview (Simulated Demo Data)")
    
    # Generate some dummy visuals just to show design
    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Simulated Revenue", "$48,930.25")
    col2.metric("Active Sessions", "3,820")
    col3.metric("Funnel Conversion Rate", "3.24%")
    col4.metric("Average Session Length", "148.5 sec")
    
    # Mock chart
    preview_df = pd.DataFrame({
        "Category": ["Electronics", "Apparel", "Home & Kitchen", "Books"],
        "Revenue": [21500.50, 14800.00, 9429.75, 3200.00]
    })
    fig = px.bar(preview_df, x="Category", y="Revenue", title="Revenue Contribution Preview",
                 color="Category", template="plotly_dark", color_discrete_sequence=px.colors.qualitative.Pastel)
    fig.update_layout(paper_bgcolor='rgba(0,0,0,0)', plot_bgcolor='rgba(0,0,0,0)')
    st.plotly_chart(fig, use_container_width=True)

else:
    # Convert dates
    df_rev["event_date"] = pd.to_datetime(df_rev["event_date"])
    df_funnel["event_date"] = pd.to_datetime(df_funnel["event_date"])
    df_sessions["event_date"] = pd.to_datetime(df_sessions["event_date"])
    df_geo["event_date"] = pd.to_datetime(df_geo["event_date"])
    
    # --- Sidebar Filters ---
    st.sidebar.image("https://images.unsplash.com/photo-1551288049-bebda4e38f71?auto=format&fit=crop&w=400&q=80", use_column_width=True)
    st.sidebar.markdown("### 🔍 Filter Analytics")
    
    min_date = df_rev["event_date"].min()
    max_date = df_rev["event_date"].max()
    
    start_date, end_date = st.sidebar.date_input(
        "Date Range",
        value=(min_date, max_date),
        min_value=min_date,
        max_value=max_date
    )
    
    # Apply Date Filters
    mask_rev = (df_rev["event_date"] >= pd.Timestamp(start_date)) & (df_rev["event_date"] <= pd.Timestamp(end_date))
    mask_fun = (df_funnel["event_date"] >= pd.Timestamp(start_date)) & (df_funnel["event_date"] <= pd.Timestamp(end_date))
    mask_ses = (df_sessions["event_date"] >= pd.Timestamp(start_date)) & (df_sessions["event_date"] <= pd.Timestamp(end_date))
    mask_geo = (df_geo["event_date"] >= pd.Timestamp(start_date)) & (df_geo["event_date"] <= pd.Timestamp(end_date))
    
    f_rev = df_rev[mask_rev]
    f_fun = df_funnel[mask_fun]
    f_ses = df_sessions[mask_ses]
    f_geo = df_geo[mask_geo]
    
    # --- KPI Metrics Cards ---
    col1, col2, col3, col4 = st.columns(4)
    
    total_rev = f_rev["total_revenue"].sum()
    total_sales = f_rev["sales_count"].sum()
    total_sessions = f_ses["total_sessions"].sum()
    
    # Calculate conversion funnel rate
    # Funnel Rate = Purchases sessions / Page View sessions
    total_page_views_sess = f_fun["sessions_page_view"].sum()
    total_purchases_sess = f_fun["sessions_purchase"].sum()
    overall_conversion = (total_purchases_sess / total_page_views_sess * 100) if total_page_views_sess > 0 else 0
    
    avg_duration = f_ses["avg_session_duration_sec"].mean()
    
    col1.metric("Total Revenue", f"${total_rev:,.2f}")
    col2.metric("Total Sales", f"{total_sales:,}")
    col3.metric("Funnels Conversion", f"{overall_conversion:.2%}")
    col4.metric("Avg Session Length", f"{avg_duration:.1f} Sec")
    
    st.markdown("---")
    
    # --- Row 1: Funnel & Revenue trends ---
    chart_col1, chart_col2 = st.columns([1, 1])
    
    with chart_col1:
        st.subheader("🛒 User Conversion Funnel")
        # Sum stages across sessions
        funnel_data = {
            "Stage": ["1. Page View", "2. Product View", "3. Add to Cart", "4. Purchase"],
            "Sessions": [
                f_fun["sessions_page_view"].sum(),
                f_fun["sessions_product_view"].sum(),
                f_fun["sessions_add_to_cart"].sum(),
                f_fun["sessions_purchase"].sum()
            ]
        }
        funnel_df = pd.DataFrame(funnel_data)
        
        # Plot Funnel
        fig_funnel = go.Figure(go.Funnel(
            y=funnel_df["Stage"],
            x=funnel_df["Sessions"],
            textinfo="value+percent initial",
            marker={"color": ["#58a6ff", "#79c0ff", "#bc8cff", "#bc8cff"]}
        ))
        fig_funnel.update_layout(
            template="plotly_dark",
            paper_bgcolor='rgba(0,0,0,0)',
            plot_bgcolor='rgba(0,0,0,0)',
            margin=dict(l=10, r=10, t=10, b=10)
        )
        st.plotly_chart(fig_funnel, use_container_width=True)
        
    with chart_col2:
        st.subheader("📈 Daily Revenue & Performance")
        # Line chart of revenue over time
        rev_over_time = f_rev.groupby("event_date")["total_revenue"].sum().reset_index()
        fig_line = px.line(
            rev_over_time, 
            x="event_date", 
            y="total_revenue",
            labels={"total_revenue": "Revenue ($)", "event_date": "Date"},
            template="plotly_dark"
        )
        fig_line.update_traces(line_color="#58a6ff", line_width=3)
        fig_line.update_layout(
            paper_bgcolor='rgba(0,0,0,0)',
            plot_bgcolor='rgba(0,0,0,0)',
            margin=dict(l=10, r=10, t=10, b=10)
        )
        st.plotly_chart(fig_line, use_container_width=True)
        
    st.markdown("---")
    
    # --- Row 2: Category share & Geo Sales ---
    chart_col3, chart_col4 = st.columns([1, 1.2])
    
    with chart_col3:
        st.subheader("🍕 Category Sales Distribution")
        cat_share = f_rev.groupby("category")["total_revenue"].sum().reset_index()
        fig_pie = px.pie(
            cat_share, 
            values="total_revenue", 
            names="category",
            color_discrete_sequence=px.colors.qualitative.Pastel,
            template="plotly_dark"
        )
        fig_pie.update_layout(
            paper_bgcolor='rgba(0,0,0,0)',
            plot_bgcolor='rgba(0,0,0,0)',
            margin=dict(l=10, r=10, t=10, b=10)
        )
        st.plotly_chart(fig_pie, use_container_width=True)
        
    with chart_col4:
        st.subheader("🌍 Geographic Revenue (Top Countries)")
        geo_share = f_geo.groupby("country")["total_revenue"].sum().reset_index()
        geo_share = geo_share.sort_values(by="total_revenue", ascending=False).head(10)
        
        fig_bar = px.bar(
            geo_share, 
            x="total_revenue", 
            y="country",
            orientation="h",
            labels={"total_revenue": "Revenue ($)", "country": "Country"},
            color="total_revenue",
            color_continuous_scale=px.colors.sequential.Purples,
            template="plotly_dark"
        )
        fig_bar.update_layout(
            paper_bgcolor='rgba(0,0,0,0)',
            plot_bgcolor='rgba(0,0,0,0)',
            showlegend=False,
            coloraxis_showscale=False,
            margin=dict(l=10, r=10, t=10, b=10)
        )
        st.plotly_chart(fig_bar, use_container_width=True)

    # --- Session Health Metrics Section ---
    st.markdown("---")
    st.subheader("🛠️ Session Performance & Bounce Rates")
    col_a, col_b, col_c = st.columns(3)
    
    avg_bounce = f_ses["bounce_rate_pct"].mean()
    avg_actions = f_ses["avg_actions_per_session"].mean()
    
    col_a.metric("Average Bounce Rate", f"{avg_bounce:.2f}%", help="Percentage of sessions with exactly 1 click")
    col_b.metric("Avg Clicks Per Session", f"{avg_actions:.1f} clicks", help="Mean number of page events per user session")
    col_c.metric("Active Operating Systems", f"{df_funnel['device'].nunique()} Devices", help="Number of unique user devices tracked")
    
    st.dataframe(
        f_ses.sort_values(by="event_date", ascending=False).style.format({
            "avg_session_duration_sec": "{:.1f}",
            "avg_actions_per_session": "{:.1f}",
            "bounce_rate_pct": "{:.2f}%"
        }),
        use_container_width=True
    )
