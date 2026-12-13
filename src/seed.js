export const SAMPLE_PRODUCTS = [
  { sku: 'MUG-001', name: 'Ceramic mug', priceCents: 1200, stock: 50 },
  { sku: 'TEE-001', name: 'Logo t-shirt', priceCents: 2500, stock: 20 },
  { sku: 'POSTER-001', name: 'Poster (A2)', priceCents: 900, stock: 5 },
  { sku: 'LAMP-001', name: 'Desk lamp', priceCents: 4900, stock: 1 },
];

/** Insert sample products; existing SKUs are left untouched. Returns rows inserted. */
export function seedProducts(db, products = SAMPLE_PRODUCTS) {
  const insert = db.prepare(
    'INSERT OR IGNORE INTO products (sku, name, price_cents, stock_on_hand) VALUES (?, ?, ?, ?)',
  );
  return products.reduce((n, p) => n + insert.run(p.sku, p.name, p.priceCents, p.stock).changes, 0);
}
