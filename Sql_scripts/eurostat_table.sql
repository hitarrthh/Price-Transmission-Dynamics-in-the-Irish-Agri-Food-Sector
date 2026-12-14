CREATE TABLE IF NOT EXISTS hicp_food (
    country_code TEXT NOT NULL,
    country_name TEXT NOT NULL,
    category_code TEXT NOT NULL,
    category_name TEXT NOT NULL,
    month_date DATE NOT NULL,   
    month_label CHAR(7) NOT NULL,
    index_2025 NUMERIC(8,2) NOT NULL,
    index_2020 NUMERIC(12,6) NOT NULL,
    
    PRIMARY KEY(country_code, category_code, month_date)
)