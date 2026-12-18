import os
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st
from dotenv import load_dotenv
from sqlalchemy import create_engine

load_dotenv()



JOINED_TABLE = "category_chain"
FIGURES_DIR = Path(__file__).resolve().parent.parent / "figures"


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
colour_map = {
    "Cereals including seeds": "#636EFA",
    "Fruit and Vegetables": "#EF553B",
    "Cattle": "#00CC96",
    "Pigs": "#AB63FA",
    "Milk": "#FFA15A",
    "Eggs": "#19D3F3"
}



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


def save_figure(fig, name):
    """Save a chart as figures/<name>.png. The same name overwrites the old
    file, so re-running the app never creates duplicate images."""
    FIGURES_DIR.mkdir(exist_ok=True)
    fig.write_image(FIGURES_DIR / f"{name}.png", width=1200,
                    height=fig.layout.height or 650, scale=2)


@st.cache_data(ttl=600)
def load_consumer():
    engine = get_engine()

    df = pd.read_sql(
        "select * from consumer_food_prices",
        engine,
        parse_dates=["date"]
    )

    return df

@st.cache_data(ttl=600)
def load_ahm05():
    engine = get_engine()
    df = pd.read_sql("select * from ahm05_clean", engine, parse_dates=["date"])
    if df.empty:
        st.warning("AHM05 data is not available in the database.")
    return df

def visualize_joined(df):
    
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
    save_figure(fig, f"joined_farm_vs_shop_{product}")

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
    save_figure(fig, "joined_price_change_by_food")
    
    return product


def visualize_eurostat(df, product):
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
    save_figure(fig, f"eurostat_country_lines_{code}")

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
    save_figure(fig, "eurostat_basket_heatmap")
    


def visualize_consumer(df):
    st.header("Consumer food price trend in Ireland")
    price_trend = df.groupby(
        "date", as_index=False
    )["index_2020"].mean()

    fig = px.line(
        price_trend,
        x="date",
        y="index_2020",
        title="Consumer Food Price Trend in Ireland",
        labels={
            "date": "Year",
            "index_2020": "Average Price Index (2020 = 100)"
        }
    )

    fig.update_traces(line_color="green", line_width=3)

    fig.update_layout(hovermode="x unified")

    st.plotly_chart(fig)
    save_figure(fig, "consumer_price_trend")
    st.header("Product category comparison")
    latest_date = df["date"].max()
    product_category = df[df["date"] == latest_date]

    product_category = product_category.groupby(
        "product_category", as_index=False
    )["index_2020"].mean()

    product_category = product_category.sort_values(
        "index_2020"
    )

    product_category["product_category"] = (
        product_category["product_category"].str.title()
    )

    fig = px.bar(
        product_category,
        x="index_2020",
        y="product_category",
        orientation="h",
        text_auto=".2f",
        title=f"Food Prices by Category - {latest_date:%B %Y}",
        labels={
            "index_2020": "Average Price Index (2020 = 100)",
            "product_category": ""
        }
    )
    fig.update_traces(marker_color="orange")

    fig.update_layout(margin_l=200)
    st.plotly_chart(fig)
    save_figure(fig, "consumer_category_comparison")

    st.header("Monthly price changes")

    monthly_change = df.groupby(
        "date", as_index=False
    )["monthly_price_change_percentage"].mean()

    fig = px.line(
        monthly_change,
        x="date",
        y="monthly_price_change_percentage",
        title="Monthly Food Price Changes in Ireland",
        labels={
            "date": "Year",
            "monthly_price_change_percentage":
                "Average Monthly Price Change (%)"
        }
    )

    fig.update_traces(line_color="blue", line_width=2)  
    fig.update_layout(hovermode="x unified")
    st.plotly_chart(fig)
    save_figure(fig, "consumer_monthly_price_change")



def visualize_ahm05(df):
    st.header("Farm output prices over time.")
    selected_product = ["Cereals including seeds", "Fruit and Vegetables", "Cattle", "Pigs", "Milk", "Eggs"]
    output_df = df[df["agricultural_product"].isin(selected_product)].copy()
    fig1 = px.line(
        output_df,
        x="date",
        y="index_2020",
        color="agricultural_product",
        color_discrete_map=colour_map,
        title="Farm Output Price Index (2020 = 100)",
        labels={
            "date": "Month",
            "index_2020": "Price Index (2020 = 100)",
            "agricultural_product": "Product"
        }
    )
    st.plotly_chart(fig1)
    save_figure(fig1, "ahm05_farm_output_prices")

    st.header("Farm output prices VS Farm input costs.")
    comp_df = df[df["code"].isin(["01","02"])]
    fig2 = px.line(
        comp_df,
        x="date",
        y="index_2020",
        color="agricultural_product",
        title="Farm Output Prices vs Farm Input Costs",
        labels={
            "date": "Month",
            "index_2020": "Price Index (2020 = 100)",
            "agricultural_product": "Category"
        },
        color_discrete_map={
            "Agricultural output price index": "#2e7d32",
            "Agricultural input price index": "#ef6c00"
        }
    )
    st.plotly_chart(fig2)
    save_figure(fig2, "ahm05_output_vs_input")

    st.header("Latest farm output price changes VS 2020.")
    selected_codes = ["01121", "01122", "01212", "01213", "01214", "01221", "01222"]
    latest_date = df["date"].max()
    latest_df = df[(df["date"] == latest_date)&(df["code"].isin(selected_codes))].copy()
    latest_df["change_vs_2020"] = latest_df["index_2020"] - 100
    latest_df = latest_df.sort_values("change_vs_2020", ascending=True)

    fig3 = px.bar(
        latest_df,
        x="change_vs_2020",
        y="agricultural_product",
        orientation="h",
        title=f"Price Change Relative to 2020 ({latest_date:%B %Y})",
        labels={
            "change_vs_2020": "Change in index points vs 2020",
            "agricultural_product": "Agricultural Product"
        }
    )
    st.plotly_chart(fig3)
    save_figure(fig3, "ahm05_latest_output_changes")

def farm_to_shelf_page():
    st.title("Farm to shelf")
    st.write("How food prices have moved from Irish farms to Irish shops, "
             "and how Ireland compares with Belgium, France and Germany.")

    joined_data, eurostat_data, eurostat_name = load_data()
    selected = visualize_joined(joined_data)
    visualize_eurostat(eurostat_data, selected)


def consumer_page():
    st.title(" Consumer prices")
    visualize_consumer(load_consumer())


def ahm05_page():
    st.title("AHM05")
    visualize_ahm05(load_ahm05())


def main():
    st.set_page_config(page_title="Farm to shelf", layout="centered")
    page = st.navigation([
        st.Page(farm_to_shelf_page, title="Farm to shelf", default=True),
        st.Page(consumer_page, title="Consumer prices"),
        st.Page(ahm05_page, title="AHM05"),
    ])
    page.run()


if __name__ == "__main__":
    main()