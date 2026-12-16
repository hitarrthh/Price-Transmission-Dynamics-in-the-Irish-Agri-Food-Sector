import os

import pandas as pd
import plotly.express as px
import streamlit as st
from dotenv import load_dotenv
from sqlalchemy import create_engine

load_dotenv()

# ============================================================
# SETTINGS
# ============================================================

JOINED_TABLE = "category_chain"

# joined product -> Eurostat food category
CATEGORY = {
    "meat": "CP0112", "dairy": "CP0114", "eggs": "CP0114", "cereals": "CP0111",
    "vegetables": "CP0117", "potatoes": "CP0117", "fruit": "CP0116",
    "fish": "CP0113", "butter": "CP0115", "sugar": "CP0118", "drinks": "CP012",
}
LABEL = {
    "CP011": "All food", "CP0111": "Cereals", "CP0112": "Meat", "CP0113": "Fish",
    "CP0114": "Milk, dairy & eggs", "CP0115": "Oils & fats", "CP0116": "Fruit & nuts",
    "CP0117": "Vegetables & potatoes", "CP0118": "Sugar & sweets",
    "CP0119": "Ready-made food", "CP012": "Soft drinks",
}
STAGE_COLOURS = {"Farm gate": "#2e7d32", "Shop shelf": "#ef6c00"}
COUNTRY_COLOURS = {"Ireland": "#009a49", "Belgium": "#b0a160",
                   "France": "#5b7fbd", "Germany": "#8c8c8c"}


# ============================================================
# DATABASE
# ============================================================
def get_engine():
    """Shared PostgreSQL connection, built from .env."""
    return create_engine(
        f"postgresql+psycopg2://{os.getenv('PG_USER')}:{os.getenv('PG_PASSWORD')}"
        f"@{os.getenv('PG_HOST')}:{os.getenv('PG_PORT')}/{os.getenv('PG_DB')}")


@st.cache_data(ttl=600)
def load_data():
    engine = get_engine()

    # Find the Eurostat table by its columns, preferring a cleaned one
    found = pd.read_sql("""
        SELECT table_schema, table_name
        FROM information_schema.columns
        WHERE column_name IN ('country_code', 'country_name', 'category_code',
                              'month_date', 'index_2020')
        GROUP BY table_schema, table_name
        HAVING COUNT(*) = 5
        ORDER BY position('clean' IN table_name) > 0 DESC,
                 position('eurostat' IN table_name) > 0 DESC, table_name
        LIMIT 1
    """, engine)
    eurostat_table = f'"{found.table_schema[0]}"."{found.table_name[0]}"'

    joined = pd.read_sql(f"SELECT * FROM {JOINED_TABLE}", engine,
                         parse_dates=["month_date"])
    eurostat = pd.read_sql(f"SELECT * FROM {eurostat_table}", engine,
                           parse_dates=["month_date"])
    return joined, eurostat, eurostat_table


def load_consumer():
    pass


def load_amh05():
    pass


# ============================================================
# JOINED + EUROSTAT CHARTS (done)
# ============================================================
def visualize_joined(df):
    """Chapters 1 and 2: what happened at the farm and in Irish shops."""
    df = df.rename(columns={"farm_index": "Farm gate", "retail_index": "Shop shelf"})
    latest_month = df["month_date"].max()

    st.header("1. From the farm to the shop")
    product = st.selectbox("Choose a food", sorted(df["group_key"].unique()),
                           format_func=str.title, index=None,
                           placeholder="Meat") or "meat"
    data = df[df["group_key"] == product].sort_values("month_date")
    last = data.iloc[-1]
    has_farm = pd.notna(last["Farm gate"])

    cols = st.columns(3)
    cols[1].metric("Shop price since 2020", f"{last['Shop shelf'] - 100:+.0f}%")
    if has_farm:
        cols[0].metric("Farm price since 2020", f"{last['Farm gate'] - 100:+.0f}%")
        gap = last["Farm gate"] - last["Shop shelf"]
        cols[2].metric("Farm minus shop", f"{gap:+.0f} points")
    else:
        cols[0].metric("Farm price since 2020", "No data")

    stages = ["Farm gate", "Shop shelf"] if has_farm else ["Shop shelf"]
    fig = px.line(data, x="month_date", y=stages, color_discrete_map=STAGE_COLOURS,
                  title=f"{product.title()}: price index (2020 = 100)",
                  labels={"month_date": "", "value": "Index", "variable": ""})
    fig.add_hline(y=100, line_dash="dot", line_color="grey")
    fig.update_layout(hovermode="x unified")
    st.plotly_chart(fig)

    st.header("2. Who has seen the bigger rise?")
    now = df[(df["month_date"] == latest_month) & df["Farm gate"].notna()]
    now = now.assign(Food=now["group_key"].str.title()).sort_values("Farm gate")
    change = now.melt("Food", ["Farm gate", "Shop shelf"], "Stage", "Index")
    change["Change"] = change["Index"] - 100
    fig = px.bar(change, x="Change", y="Food", color="Stage", barmode="group",
                 orientation="h", text_auto="+.0f",
                 color_discrete_map=STAGE_COLOURS,
                 title=f"Price change, 2020 average to {latest_month:%B %Y} (%)",
                 labels={"Change": "% change", "Food": ""})
    st.plotly_chart(fig)
    st.caption("These are price indices, not euro prices: they show how fast each "
               "price moved, not the farmer's share of the shop price. "
               "Only foods with farm data are shown here.")
    return product


def visualize_eurostat(df, product):
    """Chapters 3 and 4: Ireland's shop prices against other countries."""
    code = CATEGORY[product]
    latest_month = df["month_date"].max()

    st.header("3. How does Ireland compare?")
    data = df[df["category_code"] == code].sort_values("month_date")
    fig = px.line(data, x="month_date", y="index_2020", color="country_name",
                  color_discrete_map=COUNTRY_COLOURS,
                  title=f"{LABEL[code]}: shop price index (2020 = 100)",
                  labels={"month_date": "", "index_2020": "Index", "country_name": ""})
    fig.update_traces(line_width=1.5)
    fig.update_traces(line_width=4, selector={"name": "Ireland"})
    fig.update_layout(hovermode="x unified")
    st.plotly_chart(fig)

    st.header("4. The whole food basket")
    now = df[df["month_date"] == latest_month]
    table = now.assign(Food=now["category_code"].map(LABEL),
                       Change=now["index_2020"] - 100)
    table = table.pivot(index="Food", columns="country_name", values="Change")
    table = table[list(COUNTRY_COLOURS)].sort_values("Ireland", ascending=False)
    fig = px.imshow(table, text_auto="+.0f", aspect="auto",
                    color_continuous_scale="YlOrRd",
                    title=f"Shop price rise, 2020 average to {latest_month:%B %Y} (%)",
                    labels={"x": "", "y": "", "color": "% rise"})
    fig.update_xaxes(side="top")
    fig.update_layout(height=520, margin_t=100)
    st.plotly_chart(fig)
    st.caption("Darker means prices have risen more since 2020. It does not show "
               "which country is more expensive in euros.")


# ============================================================
# CONSUMER CHARTS (to do)
# ============================================================
def visualize_consumer(df):
    """CSV reference: date, consumer_product_name, product_category, price,
    quantity, quantity_unit, index_2020, monthly_price_change_percentage."""
    pass


# ============================================================
# AMH05 CHARTS (to do)
# ============================================================
def visualize_amh05(df):
    """CSV reference: date, code, name, value, level, base_2020_avg,
    index_2020, outlier_flag."""
    pass


# ============================================================
# PAGE
# ============================================================
def farm_to_shelf_page():
    st.title("🌾 Farm to shelf")
    st.write("How food prices have moved from Irish farms to Irish shops, "
             "and how Ireland compares with Belgium, France and Germany.")

    joined_data, eurostat_data, eurostat_name = load_data()
    selected = visualize_joined(joined_data)
    visualize_eurostat(eurostat_data, selected)
    st.caption(f"Source tables: {JOINED_TABLE} and {eurostat_name}")


def consumer_page():
    st.title("🛒 Consumer prices")
    visualize_consumer(load_consumer())


def amh05_page():
    st.title("🚜 AMH05")
    visualize_amh05(load_amh05())


def main():
    st.set_page_config(page_title="Farm to shelf", page_icon="🌾", layout="centered")
    page = st.navigation([
        st.Page(farm_to_shelf_page, title="Farm to shelf", icon="🌾", default=True),
        st.Page(consumer_page, title="Consumer prices", icon="🛒"),
        st.Page(amh05_page, title="AMH05", icon="🚜"),
    ])
    page.run()


if __name__ == "__main__":
    main()