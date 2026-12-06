-- Estrutura de persistência da FakeStore API para o marketplace Calango.
-- Aplicar manualmente no banco calango_api após a criação do volume.
-- As cargas são idempotentes: o ID da API é a chave primária e os registros
-- são atualizados quando a API retornar uma versão mais recente.

CREATE TABLE IF NOT EXISTS fakestore_users (
    id BIGINT PRIMARY KEY,
    email TEXT NOT NULL,
    username TEXT NOT NULL,
    first_name TEXT,
    last_name TEXT,
    phone TEXT,
    city TEXT,
    zipcode TEXT,
    payload JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS fakestore_products (
    id BIGINT PRIMARY KEY,
    title TEXT NOT NULL,
    price NUMERIC(14, 2) NOT NULL CHECK (price >= 0),
    category TEXT,
    description TEXT,
    image_url TEXT,
    rating_rate NUMERIC(5, 2),
    rating_count INTEGER,
    payload JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS fakestore_carts (
    id BIGINT PRIMARY KEY,
    user_id BIGINT NOT NULL,
    cart_date TIMESTAMPTZ,
    products JSONB NOT NULL DEFAULT '[]'::jsonb,
    payload JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_fakestore_users_email
    ON fakestore_users (email);

CREATE INDEX IF NOT EXISTS idx_fakestore_products_category
    ON fakestore_products (category);

CREATE INDEX IF NOT EXISTS idx_fakestore_carts_user_id
    ON fakestore_carts (user_id);

CREATE INDEX IF NOT EXISTS idx_fakestore_carts_date
    ON fakestore_carts (cart_date DESC);

CREATE INDEX IF NOT EXISTS idx_fakestore_carts_products
    ON fakestore_carts USING GIN (products);
