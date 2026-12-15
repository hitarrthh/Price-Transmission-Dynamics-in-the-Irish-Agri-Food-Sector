CREATE TABLE IF NOT EXISTS category_map(
    retail_key TEXT PRIMARY KEY  ,
    group_key TEXT NOT NULL,
    eurostat_code TEXT NOT NULL,
    farm_code TEXT
);

INSERT INTO category_map VALUES
 ('bread and cereals',       'cereals',    'CP0111', '0111'),
 ('meat',                    'meat',       'CP0112', '0121'),
 ('fish',                    'fish',       'CP0113', NULL),
 ('dairy',                   'dairy',      'CP0114', '01221'),
 ('eggs',                    'eggs',       'CP0114', '01222'),
 ('butter',                  'butter',     'CP0115', NULL),
 ('fruits',                  'fruit',      'CP0116', NULL),
 ('vegetables',              'vegetables', 'CP0117', '01121'),
 ('potatoes',                'potatoes',   'CP0117', '0113'),
 ('sugar and preserves',     'sugar',      'CP0118', NULL),
 ('non alcoholic beverages', 'drinks',     'CP012',  NULL);