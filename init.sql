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

CREATE TABLE IF NOT EXISTS customers (
    id SERIAL PRIMARY KEY,
    secret_id VARCHAR(32) NOT NULL UNIQUE,
    full_name VARCHAR(120) NOT NULL,
    phone VARCHAR(24) NOT NULL UNIQUE,
    email VARCHAR(120),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS orders (
    id SERIAL PRIMARY KEY,
    secret_id VARCHAR(32) NOT NULL UNIQUE,
    customer_id INT NOT NULL REFERENCES customers(id) ON UPDATE CASCADE ON DELETE RESTRICT,
    status VARCHAR(24) NOT NULL DEFAULT 'new' CHECK (status IN ('new', 'paid', 'shipped', 'completed', 'cancelled')),
    total_amount NUMERIC(12, 2) NOT NULL DEFAULT 0 CHECK (total_amount >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS order_items (
    id SERIAL PRIMARY KEY,
    order_id INT NOT NULL REFERENCES orders(id) ON UPDATE CASCADE ON DELETE CASCADE,
    product_id INT NOT NULL REFERENCES products(id) ON UPDATE CASCADE ON DELETE RESTRICT,
    quantity INT NOT NULL CHECK (quantity > 0),
    unit_price NUMERIC(10, 2) NOT NULL CHECK (unit_price >= 0),
    UNIQUE (order_id, product_id)
);

CREATE INDEX IF NOT EXISTS idx_products_category_id ON products(category_id);
CREATE INDEX IF NOT EXISTS idx_orders_customer_id ON orders(customer_id);
CREATE INDEX IF NOT EXISTS idx_order_items_order_id ON order_items(order_id);
CREATE INDEX IF NOT EXISTS idx_order_items_product_id ON order_items(product_id);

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

INSERT INTO products (secret_id, title, pet_type, price, stock_qty, category_id)
SELECT '33445566778899aabbccddeeff001122', 'Наполнитель комкующийся 10 л', 'cat', 890.00, 30, id
FROM categories WHERE name = 'Гигиена'
ON CONFLICT (secret_id) DO NOTHING;

INSERT INTO customers (secret_id, full_name, phone, email) VALUES
    ('9f8e7d6c5b4a39281706f5e4d3c2b1a0', 'Анна Соколова', '+79991112233', 'anna.sokolova@example.com'),
    ('0a1b2c3d4e5f6789fedcba9876543210', 'Дмитрий Волков', '+79994445566', 'd.volkov@example.com')
ON CONFLICT (phone) DO NOTHING;

INSERT INTO orders (secret_id, customer_id, status, total_amount)
SELECT '5566778899aabbccddeeff0011223344', c.id, 'paid', 2040.00
FROM customers c
WHERE c.phone = '+79991112233'
ON CONFLICT (secret_id) DO NOTHING;

INSERT INTO order_items (order_id, product_id, quantity, unit_price)
SELECT o.id, p.id, 1, p.price
FROM orders o
JOIN products p ON p.secret_id = 'a1b2c3d4e5f60718293a4b5c6d7e8f90'
WHERE o.secret_id = '5566778899aabbccddeeff0011223344'
ON CONFLICT (order_id, product_id) DO NOTHING;

INSERT INTO order_items (order_id, product_id, quantity, unit_price)
SELECT o.id, p.id, 1, p.price
FROM orders o
JOIN products p ON p.secret_id = '1029384756abcdef0123456789fedcba'
WHERE o.secret_id = '5566778899aabbccddeeff0011223344'
ON CONFLICT (order_id, product_id) DO NOTHING;