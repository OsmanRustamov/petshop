CREATE TABLE IF NOT EXISTS categories (
    id SERIAL PRIMARY KEY,
    name VARCHAR(60) NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS products (
    id SERIAL PRIMARY KEY,
    secret_id VARCHAR(32) NOT NULL UNIQUE,
    title VARCHAR(120) NOT NULL,
    pet_type VARCHAR(20) NOT NULL CHECK (pet_type IN ('cat', 'dog', 'bird', 'rodent', 'fish')),
    price NUMERIC(10, 2) NOT NULL CHECK (price >= 0),
    stock_qty INT NOT NULL DEFAULT 0 CHECK (stock_qty >= 0),
    category_id INT NOT NULL REFERENCES categories(id) ON UPDATE CASCADE ON DELETE RESTRICT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO categories (name) VALUES
    ('Корма'),
    ('Игрушки'),
    ('Аксессуары'),
    ('Гигиена')
ON CONFLICT (name) DO NOTHING;

INSERT INTO products (secret_id, title, pet_type, price, stock_qty, category_id)
SELECT 'a1b2c3d4e5f60718293a4b5c6d7e8f90', 'Сухой корм с лососем 1.5 кг', 'cat', 1490.00, 24, id
FROM categories WHERE name = 'Корма'
ON CONFLICT (secret_id) DO NOTHING;

INSERT INTO products (secret_id, title, pet_type, price, stock_qty, category_id)
SELECT '1029384756abcdef0123456789fedcba', 'Канат плетеный для собак', 'dog', 550.00, 15, id
FROM categories WHERE name = 'Игрушки'
ON CONFLICT (secret_id) DO NOTHING;