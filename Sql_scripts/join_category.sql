DROP TABLE IF EXISTS retail;

CREATE TABLE retail AS
SELECT m.group_key, m.eurostat_code, m.farm_code, r.date,
       AVG(r.index_2020) AS retail_index
FROM consumer_food_prices r
JOIN category_map m
  ON m.retail_key = CASE
                      WHEN r.consumer_item_code = '10750'             THEN 'butter'
                      WHEN r.consumer_item_code IN ('11090', '11095') THEN 'potatoes'
                      ELSE r.product_category
                    END
WHERE r.index_2020 IS NOT NULL
GROUP BY m.group_key, m.eurostat_code, m.farm_code, r.date;

DROP TABLE IF EXISTS category_chain;

CREATE TABLE category_chain AS
SELECT r.group_key,
       r.date           AS month_date,
       r.retail_index,
       f.index_2020     AS farm_index,
       h.index_2020     AS eurostat_ie_index
FROM retail r
LEFT JOIN ahm05_clean f 
ON f.code = r.farm_code AND f.date = r.date
LEFT JOIN hicp_food   h 
ON h.category_code = r.eurostat_code AND h.month_date    = r.date AND h.country_code  = 'IE';