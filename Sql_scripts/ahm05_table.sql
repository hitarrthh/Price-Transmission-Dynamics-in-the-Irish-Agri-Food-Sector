CREATE TABLE IF NOT EXISTS ahm05_clean (
    date DATE NOT NULL,
    code VARCHAR(20) NOT NULL,
    agricultural_product TEXT NOT NULL,
    value DOUBLE PRECISION,
    level INTEGER,
    base_2020_avg DOUBLE PRECISION,
    index_2020 DOUBLE PRECISION,
    outlier_flag BOOLEAN,
    PRIMARY KEY (date, code)
);