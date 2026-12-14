create table if not exists consumer_food_prices (
    consumer_item_code text not null,
    month text not null,
    statistic text not null,
    statistic_label text not null,
    date date not null,
    currency text not null,
    price double precision,
    quantity double precision not null,
    quantity_unit text not null,
    consumer_product_name text not null,
    product_category text not null,
    index_2020 double precision,
    monthly_price_change_percentage double precision,
    primary key (consumer_item_code, date)
);